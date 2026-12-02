"""Beam transforms: validate, route rejects, and aggregate by event time."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import apache_beam as beam
from apache_beam.transforms import trigger, window

from streaming.contract import ContractViolation, OrderEvent, parse

DLQ_TAG = "dead_letter"
WINDOW_SECONDS = 5 * 60
ALLOWED_LATENESS_SECONDS = 60 * 60


class ParseAndValidate(beam.DoFn):  # type: ignore[misc]
    """Valid events go to the main output; rejects go to the dead-letter tag with a reason."""

    def process(self, payload: bytes) -> Iterator[Any]:
        try:
            event = parse(payload)
        except ContractViolation as e:
            yield beam.pvalue.TaggedOutput(
                DLQ_TAG,
                {
                    "payload": payload.decode("utf-8", errors="replace"),
                    "error": str(e),
                    "rejected_at": datetime.now(UTC).isoformat(),
                },
            )
            return
        yield beam.window.TimestampedValue(event, event.event_ts.timestamp())


class ValidateEvents(beam.PTransform):  # type: ignore[misc]
    """bytes -> (valid OrderEvents with event-time timestamps, dead-letter rows)."""

    def expand(self, messages: beam.PCollection) -> beam.pvalue.DoOutputsTuple:
        return messages | "ParseAndValidate" >> beam.ParDo(ParseAndValidate()).with_outputs(DLQ_TAG, main="valid")


def _key_by_state(e: OrderEvent) -> tuple[str, tuple[int, Decimal]]:
    created = 1 if e.status == "created" else 0
    gmv = e.total_brl if e.status == "created" else Decimal(0)
    return e.state, (created, gmv)


def _sum_pairs(values: Any) -> tuple[int, Decimal]:
    orders, gmv = 0, Decimal(0)
    for o, g in values:
        orders += o
        gmv += g
    return orders, gmv


class FormatWindow(beam.DoFn):  # type: ignore[misc]
    def process(
        self,
        element: tuple[str, tuple[int, Decimal]],
        win: Any = beam.DoFn.WindowParam,
        pane: Any = beam.DoFn.PaneInfoParam,
    ) -> Iterator[dict[str, Any]]:
        state, (orders, gmv) = element
        yield {
            "window_start": win.start.to_utc_datetime().replace(tzinfo=UTC).isoformat(),
            "state": state,
            "orders": orders,
            "gmv_brl": str(gmv),
            "pane": "late" if pane.timing == beam.utils.windowed_value.PaneInfoTiming.LATE else "on_time",
        }


class OrdersPerWindow(beam.PTransform):  # type: ignore[misc]
    """New orders and GMV per state in 5-minute event-time windows.

    Fires once at the watermark, then again for each late event up to one hour,
    accumulating, so each later pane replaces the earlier one in the sink.
    """

    def expand(self, events: beam.PCollection) -> beam.PCollection:
        return (
            events
            | "Window"
            >> beam.WindowInto(
                window.FixedWindows(WINDOW_SECONDS),
                trigger=trigger.AfterWatermark(late=trigger.AfterCount(1)),
                allowed_lateness=ALLOWED_LATENESS_SECONDS,
                accumulation_mode=trigger.AccumulationMode.ACCUMULATING,
            )
            | "KeyByState" >> beam.Map(_key_by_state)
            | "Sum" >> beam.CombinePerKey(_sum_pairs)
            | "Format" >> beam.ParDo(FormatWindow())
        )
