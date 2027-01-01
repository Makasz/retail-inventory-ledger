"""Run the same messages through the warehouse and the SQLite ledger, and compare everything.

The messages reach ClickHouse through PostgreSQL, Debezium and Redpanda, as they would in
production. Three stages cover the ways they can arrive:

1. the first half is there before change capture starts, and arrives as a snapshot
2. the second half arrives while it runs
3. everything is delivered again
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

import clickhouse_connect
import psycopg

from retail_ledger.contract import ContractViolation, parse
from retail_ledger.ledger import Ledger
from retail_ledger.simulate import START, Batch, Faults, Scenario, deliver, simulate

HERE = Path(__file__).parent
CONNECT = "http://localhost:8083/connectors"
HARSH = Faults(duplicate=0.2, delay=0.3, lose=0.01, corrupt=0.01, contradict=0.01)
DAYS = 12


def hostile_payloads() -> list[str]:
    """Payloads that two parsers could easily read differently."""
    good: dict[str, Any] = {
        "schema_version": 2,
        "store_id": "hostile",
        "seq": 1,
        "event_id": "e1",
        "version": 1,
        "type": "count",
        "sku": "milk",
        "quantity": 5,
        "occurred_at": "2026-01-05T09:00:00",
        "emitted_at": "2026-01-05T09:00:00",
    }
    values: list[Any] = [
        *(None, True, False, 0, 1, -1, 1.0, 1.5, 2**31 - 1, 2**31, 2**63, 10**20),
        *("", " ", "1", "żółw", "\u0000", "\ud800", "day_close", [], {}, [1], {"a": 1}),
        *("2026-01-05", "2026-1-5T09:00:00", "2026-02-30T09:00:00", "2026-01-05T24:00:00"),
        *("2026-01-05T09:00:60", "2026-01-05T09:00:00Z", "2026-01-05 09:00:00"),
        *(
            "1999-01-05T09:00:00",
            "2099-12-31T23:59:59",
            "2100-01-01T00:00:00",
            "２026-01-05T09:00:00",
        ),
    ]
    payloads = [json.dumps({**good, field: value}) for field in good for value in values]
    payloads += [json.dumps({k: v for k, v in good.items() if k != field}) for field in good]
    payloads += [json.dumps({**good, "schema_version": 1, "qty": v}) for v in values]
    payloads += [json.dumps({**good, "type": "day_close", "seq": 2, "sku": v}) for v in values]
    text = json.dumps(good)
    payloads += [text[:cut] for cut in range(0, len(text), 7)]
    payloads += [
        "null",
        "[]",
        "1",
        '"text"',
        "{}",
        f"[{text}]",
        f" {text}\n",
        f"{text}{text}",
        f"{text},",
    ]
    payloads += [text[:-1] + extra for extra in (', "seq": 2}', ', "x": NaN}', ', "x": 01}', ",}")]
    payloads += [text[:-1] + f', "x": {"[" * n}{"]" * n}}}' for n in (10, 100)]
    return payloads


def scenarios(count: int) -> tuple[list[Batch], str]:
    """Many random histories at once, each with its own stores."""
    batches = []
    through_day = ""
    for seed in range(count):
        scenario = simulate(seed, stores=2, skus=6, days=DAYS, sales_per_day=12)
        messages = [
            {
                **m,
                "store_id": f"{seed:03}-{m['store_id']}",
                "event_id": f"{seed:03}-{m['event_id']}",
            }
            for m in scenario.messages
        ]
        through_day = scenario.through_day
        batches += [
            Batch(f"{seed:03}-{b.batch_id}", b.received_at, b.payloads)
            for b in deliver(Scenario(messages, {}, through_day), seed, HARSH)
        ]
    batches.append(Batch("hostile", f"{START}T23:00:00", hostile_payloads()))
    return sorted(batches, key=lambda b: (b.received_at, b.batch_id)), through_day


# -- The warehouse -----------------------------------------------------------------------------


def request(method: str, path: str = "", body: object = None) -> Any:
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"}
    call = urllib.request.Request(CONNECT + path, data, headers, method=method)
    with urllib.request.urlopen(call, timeout=60) as response:
        return json.loads(response.read() or b"null")


def wait_for(what: str, ready: Callable[[], bool], seconds: int = 120) -> None:
    deadline = time.monotonic() + seconds
    while not ready():
        if time.monotonic() > deadline:
            raise TimeoutError(f"gave up waiting for {what}")
        time.sleep(0.5)


class Warehouse:
    def __init__(self) -> None:
        self.postgres = psycopg.connect("postgresql://ledger:ledger@localhost/ledger")
        self.clickhouse = clickhouse_connect.get_client(username="ledger", password="ledger")

    def query(self, sql: str) -> list[tuple[Any, ...]]:
        return [tuple(row) for row in self.clickhouse.query(sql).result_rows]

    def receive(self, batches: list[Batch]) -> None:
        with self.postgres.transaction(), self.postgres.cursor() as cursor:
            with cursor.copy("COPY inbox FROM STDIN") as copy:
                for batch in batches:
                    for position, payload in enumerate(batch.payloads):
                        copy.write_row((batch.batch_id, position, batch.received_at, payload))
        self.postgres.commit()

    def start_capture(self) -> None:
        request("PUT", "/inbox/config", json.loads((HERE / "connect/inbox.json").read_text()))

    def copies(self) -> int:
        """Rows delivered to ClickHouse so far, repeated ones included."""
        ((count,),) = self.query(
            "SELECT sum(num_messages_read) FROM system.kafka_consumers WHERE table = 'inbox_queue'"
        )
        return int(count)

    def wait_until_complete(self) -> None:
        ((expected,),) = self.postgres.execute("SELECT count(*) FROM inbox").fetchall()
        wait_for(
            f"{expected} rows in bronze",
            lambda: self.query("SELECT count() FROM bronze.inbox FINAL") == [(expected,)],
        )

    def deliver_everything_again(self) -> None:
        """Forget how far change capture got, so that it takes a new snapshot."""
        ((rows,),) = self.postgres.execute("SELECT count(*) FROM inbox").fetchall()
        before = self.copies()
        request("PUT", "/inbox/stop")
        wait_for(
            "the connector to stop",
            lambda: request("GET", "/inbox/status")["connector"]["state"] == "STOPPED",
        )
        request("DELETE", "/inbox/offsets")
        request("PUT", "/inbox/resume")
        wait_for("the second delivery", lambda: self.copies() >= before + rows)

    def build(self, through_day: str) -> float:
        started = time.perf_counter()
        variables = json.dumps({"through_day": through_day})
        command = ["dbt", "build", "--project-dir", ".", "--profiles-dir", ".", "--vars", variables]
        result = subprocess.run(command, cwd=HERE / "dbt", capture_output=True, text=True)
        if result.returncode:
            raise SystemExit(result.stdout + result.stderr)
        return time.perf_counter() - started

    def results(self) -> dict[str, Counter[tuple[Any, ...]]]:
        return {
            "daily balances": Counter(
                self.query(
                    """SELECT store_id, sku, toString(day), received, sold, adjusted, closing,
                              toUInt8(has_baseline), status
                       FROM gold.daily_inventory"""
                )
            ),
            "gaps": Counter(
                self.query(
                    """SELECT store_id,
                              if(affects_from = '1970-01-01', '0001-01-01', toString(affects_from)),
                              if(resolved_from >= '2106-01-01 00:00:00', '9999-12-31T23:59:59',
                                 formatDateTime(resolved_from, '%Y-%m-%dT%H:%i:%s'))
                       FROM gold.gaps"""
                )
            ),
            "quarantined messages": Counter(
                self.query("SELECT batch_id, position, reason FROM silver.quarantine")
            ),
        }


# -- The reference ------------------------------------------------------------------------------


def reference_results(
    batches: list[Batch], through_day: str
) -> dict[str, Counter[tuple[Any, ...]]]:
    ledger = Ledger()
    for batch in batches:
        ledger.ingest(batch.batch_id, batch.payloads, batch.received_at)
    ledger.process(through_day)
    quarantined: Counter[tuple[Any, ...]] = Counter()
    for batch in batches:
        for position, payload in enumerate(batch.payloads):
            try:
                parse(payload)
            except ContractViolation as violation:
                quarantined[batch.batch_id, position, str(violation)] += 1
    return {
        "daily balances": Counter(
            ledger.db.execute(
                """SELECT store_id, sku, day, received, sold, adjusted, closing,
                          has_baseline, status FROM gold_daily_inventory"""
            )
        ),
        "gaps": Counter(ledger.db.execute("SELECT * FROM gold_gaps")),
        "quarantined messages": quarantined,
    }


def compare(warehouse: Warehouse, batches: list[Batch], through_day: str, stage: str) -> bool:
    expected = reference_results(batches, through_day)
    seconds = warehouse.build(through_day)
    actual = warehouse.results()
    print(f"\n{stage} (dbt build: {seconds:.0f} s)")
    same = True
    for name, rows in expected.items():
        missing, extra = rows - actual[name], actual[name] - rows
        same &= not missing and not extra
        different = f"{missing.total()} missing, {extra.total()} unexpected"
        print(
            f"  {name:<22}{rows.total():>8,}  {'identical' if not missing and not extra else different}"
        )
        for label, examples in (("ledger", missing), ("warehouse", extra)):
            for row in sorted(examples, key=str)[:5]:
                print(f"    only in {label}: {row}")
    return same


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--histories", type=int, default=25)
    batches, through_day = scenarios(parser.parse_args().histories)
    warehouse = Warehouse()
    if warehouse.postgres.execute("SELECT 1 FROM inbox LIMIT 1").fetchone():
        print("The warehouse already has data. Run `make warehouse-down` first.", file=sys.stderr)
        return 2
    half = len(batches) // 2
    print(f"{sum(len(b.payloads) for b in batches):,} messages in {len(batches)} batches")

    warehouse.receive(batches[:half])
    warehouse.start_capture()
    warehouse.wait_until_complete()
    same = compare(warehouse, batches[:half], "", "Snapshot of the first half")

    warehouse.receive(batches[half:])
    warehouse.wait_until_complete()
    same &= compare(warehouse, batches, through_day, "Second half, captured live")

    warehouse.deliver_everything_again()
    same &= compare(warehouse, batches, through_day, "Everything delivered twice")
    return 0 if same else 1


if __name__ == "__main__":
    sys.exit(main())
