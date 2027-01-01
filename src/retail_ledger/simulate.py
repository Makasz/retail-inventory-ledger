"""Synthetic stores, and a network that mistreats their messages."""

from __future__ import annotations

import json
import random
from dataclasses import dataclass
from datetime import date, datetime, timedelta

from retail_ledger.reconcile import Reference

START = date(2026, 1, 5)


@dataclass(frozen=True, slots=True)
class Faults:
    """Probability of each fault, per message."""

    duplicate: float = 0.03
    delay: float = 0.05
    lose: float = 0.0005
    corrupt: float = 0.0003
    contradict: float = 0.0002


NO_FAULTS = Faults(0, 0, 0, 0, 0)


@dataclass(frozen=True, slots=True)
class Scenario:
    messages: list[dict[str, object]]
    reference: Reference
    through_day: str


@dataclass(frozen=True, slots=True)
class Batch:
    batch_id: str
    received_at: str
    payloads: list[str]


def simulate(
    seed: int, *, stores: int = 5, skus: int = 20, days: int = 28, sales_per_day: int = 120
) -> Scenario:
    """Generate every message the stores sent and the balances they imply.

    The reference is kept up to date while generating. It shares no code with the pipeline.
    """
    rng = random.Random(seed)
    messages: list[dict[str, object]] = []
    reference: Reference = {}
    sku_ids = [f"SKU-{n:03}" for n in range(1, skus + 1)]

    for store_number in range(1, stores + 1):
        store = f"store-{store_number:02}"
        stock = dict.fromkeys(sku_ids, 0)
        upgrade_day = rng.randrange(days)  # stores move to schema v2 on different days
        seq = 0
        events = 0
        for offset in range(days):
            day = START + timedelta(days=offset)
            clock = datetime.combine(day, datetime.min.time()) + timedelta(hours=6)

            def send(
                event: int,
                version: int,
                kind: str,
                sku: str,
                quantity: int,
                occurred: datetime,
                emitted: datetime,
                store: str = store,
                new_schema: bool = offset >= upgrade_day,
            ) -> None:
                nonlocal seq
                seq += 1
                message: dict[str, object] = {
                    "schema_version": 2 if new_schema else 1,
                    "store_id": store,
                    "seq": seq,
                    "event_id": f"{store}-{event}",
                    "version": version,
                    "type": kind,
                    "occurred_at": occurred.isoformat(),
                    "emitted_at": emitted.isoformat(),
                }
                if kind != "day_close":
                    message["sku"] = sku
                    message["quantity" if new_schema else "qty"] = quantity
                messages.append(message)

            # Everything is counted on day one, then a seventh of the range each day.
            plan = [
                ("count", sku)
                for i, sku in enumerate(sku_ids)
                if offset == 0 or i % 7 == offset % 7
            ]
            activity = [("sale", rng.choice(sku_ids)) for _ in range(sales_per_day)]
            activity += [("receipt", sku) for sku in sku_ids if stock[sku] < 40]
            if offset:
                activity += plan
                rng.shuffle(activity)
            else:
                rng.shuffle(activity)
                activity = plan + activity

            for kind, sku in activity:
                clock += timedelta(seconds=rng.randint(60, 240))
                if kind == "count":
                    quantity = (
                        max(0, stock[sku] - rng.choice([0, 0, 0, 1, 2]))
                        if offset
                        else rng.randint(40, 120)
                    )
                    stock[sku] = quantity
                elif kind == "sale":
                    quantity = min(stock[sku], rng.randint(1, 3))
                    if not quantity:
                        continue
                    stock[sku] -= quantity
                else:
                    quantity = rng.randint(50, 100)
                    stock[sku] += quantity
                events += 1
                if rng.random() < 0.02:  # a mistake, corrected thirty seconds later
                    send(events, 1, kind, sku, quantity + rng.randint(1, 9), clock, clock)
                    send(events, 2, kind, sku, quantity, clock, clock + timedelta(seconds=30))
                else:
                    send(events, 1, kind, sku, quantity, clock, clock)
            events += 1
            clock += timedelta(seconds=60)
            send(events, 1, "day_close", "", 0, clock, clock)
            for sku, closing in stock.items():
                reference[store, sku, day.isoformat()] = closing

    return Scenario(messages, reference, (START + timedelta(days=days - 1)).isoformat())


def deliver(scenario: Scenario, seed: int, faults: Faults | None = None) -> list[Batch]:
    """Pass the messages through an unreliable network, into one batch per night."""
    faults = faults or Faults()
    rng = random.Random(seed)
    nights: dict[date, list[str]] = {}
    for message in scenario.messages:
        if rng.random() < faults.lose:
            continue
        day = date.fromisoformat(str(message["emitted_at"])[:10])
        payload = json.dumps(message)
        corrupted = rng.random() < faults.corrupt
        copies = [payload[: len(payload) // 2] if corrupted else payload]
        if rng.random() < faults.duplicate:
            copies.append(copies[0])
        # A false copy is only detectable next to the true one. See "Limits" in the README.
        if not corrupted and rng.random() < faults.contradict and "sku" in message:
            field = "quantity" if "quantity" in message else "qty"
            copies.append(json.dumps({**message, field: rng.randint(200, 300)}))
        for copy in copies:
            late = rng.randint(1, 5) if rng.random() < faults.delay else 0
            nights.setdefault(day + timedelta(days=late), []).append(copy)
    batches = []
    for night, payloads in sorted(nights.items()):
        rng.shuffle(payloads)
        received_at = f"{night + timedelta(days=1)}T02:00:00"
        batches.append(Batch(f"nightly-{night}", received_at, payloads))
    return batches
