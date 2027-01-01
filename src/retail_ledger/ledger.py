"""Bronze -> silver -> gold, incrementally and transactionally."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from collections import defaultdict
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, timedelta
from importlib.resources import files

from retail_ledger.contract import MOVEMENTS, ContractViolation, parse

FOREVER = "9999-12-31T23:59:59"
BEGINNING = "0001-01-01"

# Messages received by :known_at whose (store, seq) slot is unambiguous, reduced to the
# newest version of each business event. Arrival order plays no part in the outcome.
CURRENT_EVENTS = """
    WITH known AS (
        SELECT * FROM silver_messages WHERE store_id = :store AND received_at <= :known_at
    ),
    unambiguous AS (
        SELECT * FROM known
        WHERE seq NOT IN (SELECT seq FROM known GROUP BY seq HAVING COUNT(*) > 1)
    ),
    ranked AS (
        SELECT *, ROW_NUMBER() OVER (
            PARTITION BY event_id ORDER BY version DESC, seq DESC
        ) AS newest
        FROM unambiguous
    ),
    current AS (SELECT * FROM ranked WHERE newest = 1 AND type <> 'day_close')
"""


@dataclass(frozen=True, slots=True)
class Gap:
    affects_from: str
    resolved_from: str


@dataclass(slots=True)
class Balance:
    closing: int = 0
    has_baseline: bool = False
    received: int = 0
    sold: int = 0
    adjusted: int = 0

    def apply(self, kind: str, quantity: int) -> None:
        if kind == "count":
            # The first count sets the baseline. It says nothing about shrinkage.
            self.adjusted += quantity - self.closing if self.has_baseline else 0
            self.closing = quantity
            self.has_baseline = True
            return
        self.closing += MOVEMENTS[kind] * quantity
        if kind == "sale":
            self.sold += quantity
        else:
            self.received += quantity

    def start_day(self) -> None:
        self.received = self.sold = self.adjusted = 0


class BatchConflict(ValueError):
    """A batch id was reused for different content."""


class Ledger:
    def __init__(self, path: str = ":memory:") -> None:
        self.db = sqlite3.connect(path, isolation_level=None)
        self.db.executescript(files("retail_ledger").joinpath("schema.sql").read_text("utf-8"))

    def close(self) -> None:
        self.db.close()

    @contextmanager
    def _transaction(self) -> Iterator[None]:
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            self.db.execute("ROLLBACK")
            raise
        self.db.execute("COMMIT")

    # -- Bronze -----------------------------------------------------------------

    def ingest(self, batch_id: str, payloads: Sequence[str], received_at: str) -> bool:
        """Store a batch as it arrived. Returns False if it was already ingested."""
        digest = hashlib.sha256(json.dumps(list(payloads)).encode()).hexdigest()
        with self._transaction():
            seen = self.db.execute(
                "SELECT content_hash FROM bronze_batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            if seen:
                if seen[0] != digest:
                    raise BatchConflict(f"batch {batch_id!r} was already ingested differently")
                return False
            self.db.execute(
                "INSERT INTO bronze_batches VALUES (?, ?, ?)", (batch_id, digest, received_at)
            )
            self.db.executemany(
                "INSERT INTO bronze_messages (batch_id, payload) VALUES (?, ?)",
                ((batch_id, payload) for payload in payloads),
            )
        return True

    # -- Silver and gold ----------------------------------------------------------

    def process(self, through_day: str | None = None) -> None:
        """Bring silver and gold up to date with bronze, in one transaction.

        `through_day` is the last day that stores should have reported. A store that has
        not closed that day is treated as having messages missing.
        """
        with self._transaction():
            touched = self._load_silver()
            self._refresh_gold(touched, through_day)

    def rebuild(self, through_day: str | None = None) -> None:
        """Recreate silver and gold from bronze, for example after a contract change."""
        with self._transaction():
            previous = self.db.execute("SELECT through_day FROM pipeline_state").fetchone()[0]
            for table in ("silver_messages", "quarantine", "gold_daily_inventory", "gold_gaps"):
                self.db.execute(f"DELETE FROM {table}")
            self.db.execute("UPDATE pipeline_state SET last_bronze_id = 0, through_day = ''")
            self._refresh_gold(self._load_silver(), max(previous, through_day or ""))

    def _load_silver(self) -> dict[str, str]:
        """Load new bronze rows. Returns the earliest day to recompute for each store."""
        rows = self.db.execute(
            """SELECT bronze_id, payload, received_at
               FROM bronze_messages JOIN bronze_batches USING (batch_id)
               WHERE bronze_id > (SELECT last_bronze_id FROM pipeline_state)
               ORDER BY bronze_id"""
        ).fetchall()
        changed: set[tuple[str, str]] = set()
        for bronze_id, payload, received_at in rows:
            try:
                m = parse(payload)
            except ContractViolation as violation:
                self.db.execute("INSERT INTO quarantine VALUES (?, ?)", (bronze_id, str(violation)))
                continue
            inserted = self.db.execute(
                "INSERT OR IGNORE INTO silver_messages VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (
                    m.store_id,
                    m.seq,
                    m.content_hash,
                    m.event_id,
                    m.version,
                    m.type,
                    m.sku,
                    m.quantity,
                    m.occurred_at,
                    m.emitted_at,
                    received_at,
                ),
            )
            if inserted.rowcount:
                # A payload that contradicts this one may belong to another event, which
                # has just become ambiguous and must be recomputed as well.
                changed.update(
                    (m.store_id, event_id)
                    for (event_id,) in self.db.execute(
                        "SELECT event_id FROM silver_messages WHERE store_id = ? AND seq = ?",
                        (m.store_id, m.seq),
                    )
                )
        if rows:
            self.db.execute("UPDATE pipeline_state SET last_bronze_id = ?", (rows[-1][0],))

        touched: dict[str, str] = {}
        for store, event_id in changed:
            # Every version counts: a correction can move an event to another moment.
            (day,) = self.db.execute(
                """SELECT MIN(substr(occurred_at, 1, 10)) FROM silver_messages
                   WHERE store_id = ? AND event_id = ?""",
                (store, event_id),
            ).fetchone()
            touched[store] = min(day, touched.get(store, day))
        return touched

    def _refresh_gold(self, touched: dict[str, str], through_day: str | None) -> None:
        (previous,) = self.db.execute("SELECT through_day FROM pipeline_state").fetchone()
        (latest,) = self.db.execute(
            "SELECT COALESCE(MAX(substr(emitted_at, 1, 10)), '') FROM silver_messages"
        ).fetchone()
        through = max(previous, latest, through_day or "")
        if not through:
            return
        starts = dict(touched)
        if through > previous:
            for (store,) in self.db.execute("SELECT DISTINCT store_id FROM silver_messages"):
                starts.setdefault(store, _next_day(previous) if previous else through)
        for store, start in starts.items():
            self._recompute_balances(store, start, through)
            self._recompute_trust(store, through)
        self.db.execute("UPDATE pipeline_state SET through_day = ?", (through,))

    def _recompute_balances(self, store: str, start: str, through: str) -> None:
        balances: dict[str, Balance] = defaultdict(Balance)
        for sku, closing, has_baseline in self.db.execute(
            """SELECT sku, closing, has_baseline FROM gold_daily_inventory
               WHERE store_id = ? AND day = ?""",
            (store, _previous_day(start)),
        ):
            balances[sku] = Balance(closing, bool(has_baseline))

        events: dict[str, list[tuple[str, str, int]]] = defaultdict(list)
        for day, sku, kind, quantity in self.db.execute(
            CURRENT_EVENTS
            + """SELECT substr(occurred_at, 1, 10), sku, type, quantity FROM current
                 WHERE occurred_at >= :start ORDER BY occurred_at, seq""",
            {"store": store, "known_at": FOREVER, "start": start},
        ):
            events[day].append((sku, kind, quantity))

        self.db.execute(
            "DELETE FROM gold_daily_inventory WHERE store_id = ? AND day >= ?", (store, start)
        )
        for day in _days(start, through):
            for balance in balances.values():
                balance.start_day()
            for sku, kind, quantity in events[day]:
                balances[sku].apply(kind, quantity)
            self.db.executemany(
                """INSERT INTO gold_daily_inventory
                   (store_id, sku, day, received, sold, adjusted, closing, has_baseline)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    (store, sku, day, b.received, b.sold, b.adjusted, b.closing, b.has_baseline)
                    for sku, b in balances.items()
                ),
            )

    def _recompute_trust(self, store: str, through: str) -> None:
        """Mark as suspect every balance that a missing message could have changed.

        This covers the store's whole history: one late message can clear days well
        before its own.
        """
        messages = self.db.execute(
            """SELECT seq, MIN(type), MIN(emitted_at) FROM silver_messages
               WHERE store_id = ? GROUP BY seq HAVING COUNT(*) = 1 ORDER BY seq""",
            (store,),
        )
        gaps = list(find_gaps(messages, through))
        self.db.execute("DELETE FROM gold_gaps WHERE store_id = ?", (store,))
        self.db.executemany(
            "INSERT OR IGNORE INTO gold_gaps VALUES (?, ?, ?)",
            ((store, gap.affects_from, gap.resolved_from) for gap in gaps),
        )

        last_count_on: dict[tuple[str, str], str] = {
            (sku, day): moment
            for sku, day, moment in self.db.execute(
                CURRENT_EVENTS
                + """SELECT sku, substr(occurred_at, 1, 10), MAX(occurred_at)
                     FROM current WHERE type = 'count' GROUP BY 1, 2""",
                {"store": store, "known_at": FOREVER},
            )
        }
        last_count: dict[str, str] = {}
        unresolved_until: dict[str, str] = {}  # day -> when its latest gap is resolved
        changes = []
        for sku, day, has_baseline, status in self.db.execute(
            """SELECT sku, day, has_baseline, status FROM gold_daily_inventory
               WHERE store_id = ? ORDER BY day""",
            (store,),
        ):
            if day not in unresolved_until:
                unresolved_until[day] = max(
                    (gap.resolved_from for gap in gaps if gap.affects_from <= day), default=""
                )
            last_count[sku] = last_count_on.get((sku, day), last_count.get(sku, ""))
            trusted = has_baseline and last_count[sku] >= unresolved_until[day]
            new_status = "verified" if trusted else "suspect"
            if new_status != status:
                changes.append((new_status, store, day, sku))
        self.db.executemany(
            """UPDATE gold_daily_inventory SET status = ?
               WHERE store_id = ? AND day = ? AND sku = ?""",
            changes,
        )

    # -- Queries --------------------------------------------------------------------

    def on_hand(self, store: str, sku: str, at: str, known_at: str = FOREVER) -> int | None:
        """Stock at the moment `at`, using only what had been received by `known_at`.

        Returns None if no physical count anchors the balance yet.
        """
        row = self.db.execute(
            CURRENT_EVENTS
            + """, relevant AS (
                    SELECT * FROM current WHERE sku = :sku AND occurred_at <= :at
                ),
                anchor AS (
                    SELECT quantity, occurred_at, seq FROM relevant WHERE type = 'count'
                    ORDER BY occurred_at DESC, seq DESC LIMIT 1
                )
                SELECT anchor.quantity + COALESCE((
                    SELECT SUM(CASE type WHEN 'sale' THEN -quantity ELSE quantity END)
                    FROM relevant
                    WHERE (occurred_at, seq) > (anchor.occurred_at, anchor.seq)
                ), 0) FROM anchor""",
            {"store": store, "sku": sku, "at": at, "known_at": known_at},
        ).fetchone()
        return None if row is None else int(row[0])

    def snapshot(self) -> list[tuple[object, ...]]:
        """All of gold, in a stable order, for comparing two ledgers."""
        return self.db.execute(
            "SELECT * FROM gold_daily_inventory ORDER BY store_id, day, sku"
        ).fetchall()


def find_gaps(messages: Iterable[tuple[int, str, str]], through: str) -> Iterator[Gap]:
    """Locate missing sequence numbers in (seq, type, emitted_at) rows ordered by seq.

    A missing message was emitted between its neighbours, so it can change nothing before
    the day of the previous one, and nothing once stock is counted after the next one.
    """
    previous_seq = 0
    affects_from = BEGINNING
    last_closed = ""
    for seq, kind, emitted_at in messages:
        if seq > previous_seq + 1:
            yield Gap(affects_from, emitted_at)
        day = emitted_at[:10]
        previous_seq = seq
        if kind == "day_close":
            last_closed = day
            affects_from = _next_day(day)
        else:
            affects_from = day
    if last_closed < through:
        yield Gap(affects_from, FOREVER)


def _next_day(day: str) -> str:
    return (date.fromisoformat(day) + timedelta(days=1)).isoformat()


def _previous_day(day: str) -> str:
    return (date.fromisoformat(day) - timedelta(days=1)).isoformat()


def _days(start: str, through: str) -> Iterator[str]:
    day = start
    while day <= through:
        yield day
        day = _next_day(day)
