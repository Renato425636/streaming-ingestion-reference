# streaming-ingestion-reference

[![ci](https://github.com/Renato425636/streaming-ingestion-reference/actions/workflows/ci.yml/badge.svg)](https://github.com/Renato425636/streaming-ingestion-reference/actions/workflows/ci.yml)
![Apache Beam](https://img.shields.io/badge/Apache_Beam-Dataflow-E25A1C?logo=apache&logoColor=white)
![Terraform](https://img.shields.io/badge/Terraform-tested-7B42BC?logo=terraform&logoColor=white)
![License](https://img.shields.io/badge/license-MIT-informational)

<img src="docs/cover.png" alt="streaming-ingestion-reference" width="100%">

Near-real-time ingestion from **Pub/Sub to BigQuery with Apache Beam**: every message is validated against an event contract, rejects go to a dead-letter table with the reason, and metrics are aggregated by **event time** in 5-minute windows that are revised when late data arrives. The infrastructure is Terraform, tested with a mocked provider.

This is a from-scratch reference implementation with synthetic events. It is the shape of event-driven pipelines I build on GCP, and the hot path of the [near-real-time orders case study](https://github.com/Renato425636/data-system-design/blob/main/case-studies/near-real-time-orders.md).

## Architecture

```mermaid
flowchart LR
  P[Producer] --> T[Pub/Sub orders-events<br/>7-day retention]
  T --> S[subscription orders-ingest]
  S -- undeliverable after 10 attempts --> DT[Pub/Sub dead-letter topic]
  S --> B[Beam / Dataflow]
  B -- contract OK --> R[(raw_order_events<br/>partition event_ts · cluster order_id)]
  B -- contract violation + reason --> D[(order_events_dead_letter)]
  B -- 5-min event-time windows --> M[(orders_per_5min<br/>on-time pane, then late panes)]
  R -. nightly reconciliation .-> DBT[dbt batch layer]
  A[[Alert: oldest unacked message > 5 min]] -.-> S
```

## Design decisions

| Decision | Rejected alternative | Impact |
|---|---|---|
| Validate against a contract and route violations to a dead-letter table with the reason | Let the job fail on bad input, or drop it silently | A bad producer deploy becomes a queue of explainable rejects; the pipeline keeps running and nothing is lost |
| Aggregate by **event time** with a watermark | Processing time | A network delay does not move an order into the wrong window |
| Allowed lateness of 1 hour, accumulating panes | Discard late events | Late orders correct the window; each later pane supersedes the earlier one |
| Events later than 1 hour still land in the raw table | Keep every window open | Bounded streaming state; the batch layer reconciles from raw, so finance numbers stay exact |
| Tables owned by Terraform, job writes with `CREATE_NEVER` | Job creates tables on first write | Schema changes go through review, not through a deploy |
| Storage Write API | Legacy streaming inserts | Lower cost per GB and exactly-once semantics available on the sink |
| Alert on oldest unacked message age | Alert on job failures | Alerts track the freshness SLO the consumer cares about |

## What the tests prove

Tests run on Beam's DirectRunner with `TestStream`, which controls the watermark, so event-time behaviour is tested deterministically:

| Test | Asserts |
|---|---|
| contract violations | malformed JSON, missing fields, unknown status, bad or negative amount and naive timestamps are each rejected **with a reason** |
| dead-letter routing | invalid messages reach the dead-letter output and valid ones continue; nothing crashes |
| event-time windows | two orders at 12:01 and 12:02 land in the 12:00 window, one at 12:06 in 12:05, both fire **on time** when the watermark passes |
| late data | an order for 12:03 arriving after the watermark re-fires the 12:00 window as a **late pane** with the corrected total |
| beyond allowed lateness | a very late event is left out of the metrics but **still written to raw** for batch reconciliation |
| Terraform (mocked) | dead-letter policy, partitioned raw table with required partition filter, CMEK on tables, minimum retention enforced |

## Run

```bash
pip install -e ".[dev]"
pytest                                            # Beam DirectRunner, no cloud needed
terraform -chdir=terraform init -backend=false && terraform -chdir=terraform test

# deploy (needs a project)
terraform -chdir=terraform apply -var project_id=$PROJECT -var kms_key_name=$KEY
python -m streaming.pipeline --runner=DataflowRunner --project=$PROJECT \
  --region=southamerica-east1 --subscription=projects/$PROJECT/subscriptions/orders-ingest \
  --dataset=$PROJECT:streaming --streaming --enable_streaming_engine
```

## Related writing

- [Migrating legacy pipelines to serverless without losing trust in the data](https://renato425636.github.io/blog/migracao-serverless/)
- [Sharing data across 15 teams without copying tables](https://renato425636.github.io/blog/compartilhar-sem-copiar/)

## Author

**Renato Parente**, Data Engineer · São Paulo, Brazil

[Portfolio](https://renato425636.github.io/) · [Blog](https://renato425636.github.io/blog/) · [LinkedIn](https://linkedin.com/in/renato-assis-schiavon-parente) · [GitHub](https://github.com/Renato425636) · renatoassisparente@gmail.com

## License

MIT
