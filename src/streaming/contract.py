"""The event contract the producer agreed to.

Every message is validated before it reaches BigQuery. A message that breaks
the contract is routed to the dead-letter table with the reason, so a bad
producer deploy degrades into a queue of explainable rejects instead of a
pipeline crash or silently corrupted tables.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any

STATUSES = frozenset({"created", "paid", "shipped", "delivered", "cancelled"})
REQUIRED = ("event_id", "order_id", "customer_id", "status", "total_brl", "event_ts")


class ContractViolation(ValueError):
    """The message does not satisfy the event contract."""


@dataclass(frozen=True)
class OrderEvent:
    event_id: str
    order_id: str
    customer_id: str
    state: str
    status: str
    total_brl: Decimal
    event_ts: datetime

    def to_row(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "order_id": self.order_id,
            "customer_id": self.customer_id,
            "state": self.state,
            "status": self.status,
            "total_brl": str(self.total_brl),
            "event_ts": self.event_ts.isoformat(),
        }


def parse(payload: bytes) -> OrderEvent:
    """Decode and validate one message. Raises ContractViolation with a reason."""
    try:
        data = json.loads(payload)
    except (ValueError, UnicodeDecodeError) as e:
        raise ContractViolation(f"not valid JSON: {e}") from None
    if not isinstance(data, dict):
        raise ContractViolation("payload must be a JSON object")

    missing = [f for f in REQUIRED if data.get(f) in (None, "")]
    if missing:
        raise ContractViolation(f"missing required fields: {', '.join(missing)}")

    status = str(data["status"]).strip().lower()
    if status not in STATUSES:
        raise ContractViolation(f"unknown status: {data['status']!r}")

    try:
        total = Decimal(str(data["total_brl"]))
    except InvalidOperation:
        raise ContractViolation(f"total_brl is not a number: {data['total_brl']!r}") from None
    if total < 0:
        raise ContractViolation("total_brl must be >= 0")

    try:
        ts = datetime.fromisoformat(str(data["event_ts"]).replace("Z", "+00:00"))
    except ValueError:
        raise ContractViolation(f"event_ts is not ISO 8601: {data['event_ts']!r}") from None
    if ts.tzinfo is None:
        raise ContractViolation("event_ts must include a time zone")

    return OrderEvent(
        event_id=str(data["event_id"]),
        order_id=str(data["order_id"]),
        customer_id=str(data["customer_id"]),
        state=str(data.get("state") or "unknown").upper(),
        status=status,
        total_brl=total,
        event_ts=ts,
    )
