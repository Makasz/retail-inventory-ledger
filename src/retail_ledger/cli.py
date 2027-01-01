"""Command line: `demo` audits a simulated month, `bench` times incremental updates."""

from __future__ import annotations

import argparse
import json
import time
from collections import defaultdict

from retail_ledger.contract import MOVEMENTS
from retail_ledger.ledger import Ledger
from retail_ledger.reconcile import Reference, reconcile
from retail_ledger.simulate import Batch, deliver, simulate


def naive_errors(batches: list[Batch], reference: Reference) -> int:
    """Wrong balances if each valid message is simply applied once, in order of arrival."""
    stock: dict[tuple[str, str], int] = defaultdict(int)
    closing: dict[tuple[str, str, str], int] = {}
    days = sorted({day for _, _, day in reference})
    pairs = {(store, sku) for store, sku, _ in reference}
    for index, day in enumerate(days):
        for payload in batches[index].payloads if index < len(batches) else []:
            try:
                m = json.loads(payload)
            except json.JSONDecodeError:
                continue
            if m["type"] == "day_close":
                continue
            key = (m["store_id"], m["sku"])
            quantity = m.get("quantity", m.get("qty"))
            if m["type"] == "count":
                stock[key] = quantity
            else:
                stock[key] += MOVEMENTS[m["type"]] * quantity
        for store, sku in pairs:
            closing[store, sku, day] = stock[store, sku]
    return sum(closing[key] != expected for key, expected in reference.items())


def demo(seed: int) -> int:
    scenario = simulate(seed)
    batches = deliver(scenario, seed)
    ledger = Ledger()
    for batch in batches:
        ledger.ingest(batch.batch_id, batch.payloads, batch.received_at)
        ledger.process()
    ledger.process(scenario.through_day)
    report = reconcile(ledger, scenario.reference)
    naive = naive_errors(batches, scenario.reference)
    received = sum(len(batch.payloads) for batch in batches)
    (quarantined,) = ledger.db.execute("SELECT COUNT(*) FROM quarantine").fetchone()

    def line(label: str, count: int) -> None:
        print(f"  {label:<36}{count:>8,}{count / report.checked:>9.1%}")

    print(f"Sent {len(scenario.messages):,} messages, received {received:,}, ", end="")
    print(f"quarantined {quarantined:,}.")
    print(f"Checked {report.checked:,} daily balances against the reference.\n")
    print("Naive pipeline")
    line("wrong, with no warning", naive)
    print("Ledger")
    line("verified", report.verified)
    line("suspect", report.checked - report.verified)
    line("wrong, and marked suspect", report.flagged_errors)
    line("wrong, with no warning", len(report.silent_errors))
    return 1 if report.silent_errors else 0


def bench(seed: int) -> int:
    scenario = simulate(seed, stores=20, skus=50, days=60, sales_per_day=300)
    batches = deliver(scenario, seed)
    ledger = Ledger()
    nightly = []
    for batch in batches:
        ledger.ingest(batch.batch_id, batch.payloads, batch.received_at)
        started = time.perf_counter()
        ledger.process()
        nightly.append(time.perf_counter() - started)
    incremental = ledger.snapshot()
    started = time.perf_counter()
    ledger.rebuild()
    full = time.perf_counter() - started
    if ledger.snapshot() != incremental:
        print("Incremental result differs from rebuild")
        return 1
    last = nightly[len({day for _, _, day in scenario.reference}) - 1]
    print(f"{sum(len(b.payloads) for b in batches):,} messages, {len(incremental):,} gold rows")
    print(f"Full rebuild           {full:7.2f} s")
    print(f"Update for day 60      {last:7.2f} s  ({full / last:.0f}x faster, identical result)")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(prog="retail-ledger", description=__doc__)
    parser.add_argument("command", choices=["demo", "bench"])
    parser.add_argument("--seed", type=int, default=7)
    arguments = parser.parse_args()
    return {"demo": demo, "bench": bench}[arguments.command](arguments.seed)
