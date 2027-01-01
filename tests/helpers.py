"""Short builders for hand-written scenarios. One store, one SKU, times as 'dayThh:mm'."""

from __future__ import annotations

import json
from typing import Any

from retail_ledger.ledger import Ledger

STORE, SKU = "s1", "milk"


def message(seq: int, kind: str, quantity: int, at: str, **overrides: Any) -> str:
    moment = f"2026-01-{at}:00"
    return json.dumps(
        {
            "schema_version": 2,
            "store_id": STORE,
            "seq": seq,
            "event_id": f"e{seq}",
            "version": 1,
            "type": kind,
            "sku": SKU,
            "quantity": quantity,
            "occurred_at": moment,
            "emitted_at": moment,
            **overrides,
        }
    )


def ledger_of(*batches: list[str]) -> Ledger:
    """Process each batch separately, received on consecutive nights from 2 January."""
    ledger = Ledger()
    for number, batch in enumerate(batches):
        ledger.ingest(f"b{number}", batch, f"2026-01-{number + 2:02}T02:00:00")
        ledger.process()
    return ledger


def gold(ledger: Ledger) -> dict[str, tuple[int, str]]:
    return {
        day: (closing, status)
        for day, closing, status in ledger.db.execute(
            "SELECT substr(day, 9), closing, status FROM gold_daily_inventory ORDER BY day"
        )
    }
