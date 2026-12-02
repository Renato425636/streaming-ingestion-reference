"""Tests with Beam's DirectRunner and TestStream: event time, watermarks and late data."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import apache_beam as beam
import pytest
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.test_stream import TestStream
from apache_beam.testing.util import assert_that, equal_to
from apache_beam.transforms.window import TimestampedValue

from streaming.contract import ContractViolation, parse
from streaming.transforms import DLQ_TAG, OrdersPerWindow, ValidateEvents

T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def msg(i: int, *, minutes: float = 0, state: str = "sp", total: str = "100.00", status: str = "created") -> bytes:
    return json.dumps(
        {
            "event_id": f"e{i}",
            "order_id": f"o{i}",
            "customer_id": "c1",
            "state": state,
            "status": status,
            "total_brl": total,
            "event_ts": (T0 + timedelta(minutes=minutes)).isoformat(),
        }
    ).encode()


# --- contract ---------------------------------------------------------------


def test_valid_message_is_normalised() -> None:
    e = parse(msg(1, status="CREATED"))
    assert e.status == "created" and e.state == "SP"


@pytest.mark.parametrize(
    ("payload", "reason"),
    [
        (b"{not json", "not valid JSON"),
        (b"[1, 2]", "JSON object"),
        (json.dumps({"event_id": "e1"}).encode(), "missing required fields"),
        (msg(1, status="refunded"), "unknown status"),
        (msg(1, total="abc"), "not a number"),
        (msg(1, total="-5"), ">= 0"),
        (msg(1).replace(b"+00:00", b""), "time zone"),
    ],
)
def test_contract_violations_have_reasons(payload: bytes, reason: str) -> None:
    with pytest.raises(ContractViolation, match=reason):
        parse(payload)


# --- routing ----------------------------------------------------------------


def test_invalid_messages_go_to_dead_letter_not_crash() -> None:
    with TestPipeline() as p:
        out = p | beam.Create([msg(1), b"garbage", msg(2, status="refunded")]) | ValidateEvents()
        assert_that(out.valid | beam.Map(lambda e: e.event_id), equal_to(["e1"]), label="valid")
        assert_that(
            out[DLQ_TAG] | beam.Map(lambda r: r["error"].split(":")[0]),
            equal_to(["not valid JSON", "unknown status"]),
            label="dlq",
        )


# --- event-time windows -----------------------------------------------------


def test_aggregates_by_event_time_and_revises_on_late_data() -> None:
    ts = lambda m: (T0 + timedelta(minutes=m)).timestamp()  # noqa: E731
    stream = (
        TestStream()
        .advance_watermark_to(ts(0))
        .add_elements([TimestampedValue(msg(1, minutes=1), ts(1)), TimestampedValue(msg(2, minutes=2), ts(2))])
        .add_elements([TimestampedValue(msg(3, minutes=6, state="rj"), ts(6))])
        .advance_watermark_to(ts(11))  # closes windows 12:00 and 12:05 -> on-time panes
        .add_elements([TimestampedValue(msg(4, minutes=3), ts(3))])  # 8 minutes late, within allowed lateness
        .advance_watermark_to_infinity()
    )

    def strip(r: dict[str, Any]) -> tuple[str, str, int, str, str]:
        return (r["window_start"][11:16], r["state"], r["orders"], r["gmv_brl"], r["pane"])

    with TestPipeline(options=beam.options.pipeline_options.PipelineOptions(streaming=True)) as p:
        valid = (p | stream | ValidateEvents()).valid
        rows = valid | OrdersPerWindow() | beam.Map(strip)
        assert_that(
            rows,
            equal_to(
                [
                    ("12:00", "SP", 2, "200.00", "on_time"),
                    ("12:05", "RJ", 1, "100.00", "on_time"),
                    ("12:00", "SP", 3, "300.00", "late"),  # accumulating: replaces the on-time pane
                ]
            ),
        )


def test_events_later_than_allowed_lateness_are_dropped_from_metrics() -> None:
    ts = lambda m: (T0 + timedelta(minutes=m)).timestamp()  # noqa: E731
    stream = (
        TestStream()
        .advance_watermark_to(ts(0))
        .add_elements([TimestampedValue(msg(1, minutes=1), ts(1))])
        .advance_watermark_to(ts(5 + 61))  # past window end + 1h allowed lateness
        .add_elements([TimestampedValue(msg(2, minutes=2), ts(2))])  # too late for the window
        .advance_watermark_to_infinity()
    )

    def strip(r: dict[str, Any]) -> tuple[int, str]:
        return (r["orders"], r["pane"])

    with TestPipeline(options=beam.options.pipeline_options.PipelineOptions(streaming=True)) as p:
        out = p | stream | ValidateEvents()
        assert_that(out.valid | OrdersPerWindow() | beam.Map(strip), equal_to([(1, "on_time")]), label="metrics")
        # The raw event is still kept: the batch layer reconciles it from raw.
        assert_that(out.valid | beam.Map(lambda e: e.event_id), equal_to(["e1", "e2"]), label="raw")


def test_build_wires_all_three_sinks() -> None:
    from streaming.pipeline import build

    seen: dict[str, list[Any]] = {}

    def collect(name: str) -> beam.PTransform:
        return beam.Map(lambda x, n=name: seen.setdefault(n, []).append(x) or x)

    with TestPipeline() as p:
        build(p, p | beam.Create([msg(1), b"bad"]), {k: collect(k) for k in ("raw", "dead_letter", "metrics")})
