"""Pub/Sub -> validate -> BigQuery (raw events, dead letters, windowed metrics).

Run on Dataflow:

    python -m streaming.pipeline \
      --runner=DataflowRunner --project=$PROJECT --region=southamerica-east1 \
      --subscription=projects/$PROJECT/subscriptions/orders-ingest \
      --dataset=$PROJECT:streaming --streaming --enable_streaming_engine
"""

from __future__ import annotations

import argparse
from typing import Any

import apache_beam as beam
from apache_beam.io.gcp.bigquery import BigQueryDisposition, WriteToBigQuery
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

from streaming.transforms import DLQ_TAG, OrdersPerWindow, ValidateEvents

RAW_SCHEMA = (
    "event_id:STRING,order_id:STRING,customer_id:STRING,state:STRING,status:STRING,total_brl:NUMERIC,event_ts:TIMESTAMP"
)
DLQ_SCHEMA = "payload:STRING,error:STRING,rejected_at:TIMESTAMP"
METRICS_SCHEMA = "window_start:TIMESTAMP,state:STRING,orders:INTEGER,gmv_brl:NUMERIC,pane:STRING"


def build(p: beam.Pipeline, messages: beam.PCollection, sinks: dict[str, Any]) -> None:
    validated = messages | "Validate" >> ValidateEvents()
    valid, rejects = validated.valid, validated[DLQ_TAG]

    _ = valid | "ToRow" >> beam.Map(lambda e: e.to_row()) | "WriteRaw" >> sinks["raw"]
    _ = rejects | "WriteDLQ" >> sinks["dead_letter"]
    _ = valid | "OrdersPerWindow" >> OrdersPerWindow() | "WriteMetrics" >> sinks["metrics"]


def _bq(table: str, schema: str) -> WriteToBigQuery:
    return WriteToBigQuery(
        table,
        schema=schema,
        method=WriteToBigQuery.Method.STORAGE_WRITE_API,
        create_disposition=BigQueryDisposition.CREATE_NEVER,  # tables are owned by Terraform
        write_disposition=BigQueryDisposition.WRITE_APPEND,
    )


def run(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--subscription", required=True)
    parser.add_argument("--dataset", required=True, help="project:dataset")
    args, beam_args = parser.parse_known_args(argv)

    options = PipelineOptions(beam_args, save_main_session=True)
    options.view_as(StandardOptions).streaming = True
    with beam.Pipeline(options=options) as p:
        messages = p | "ReadPubSub" >> beam.io.ReadFromPubSub(subscription=args.subscription)
        build(
            p,
            messages,
            {
                "raw": _bq(f"{args.dataset}.raw_order_events", RAW_SCHEMA),
                "dead_letter": _bq(f"{args.dataset}.order_events_dead_letter", DLQ_SCHEMA),
                "metrics": _bq(f"{args.dataset}.orders_per_5min", METRICS_SCHEMA),
            },
        )


if __name__ == "__main__":
    run()
