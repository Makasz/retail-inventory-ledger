"""Compare gold with an independent reference, and separate flagged from silent errors."""

from __future__ import annotations

from dataclasses import dataclass, field

from retail_ledger.ledger import Ledger

Key = tuple[str, str, str]  # store, sku, day
Reference = dict[Key, int]


@dataclass(slots=True)
class Report:
    checked: int = 0
    verified: int = 0
    flagged_errors: int = 0
    silent_errors: list[Key] = field(default_factory=list)


def reconcile(ledger: Ledger, reference: Reference) -> Report:
    """A wrong balance marked suspect is a known problem. Marked verified, it is a silent error."""
    gold = {
        (store, sku, day): (closing, status)
        for store, sku, day, closing, status in ledger.db.execute(
            "SELECT store_id, sku, day, closing, status FROM gold_daily_inventory"
        )
    }
    gaps = ledger.db.execute("SELECT store_id, affects_from FROM gold_gaps").fetchall()
    report = Report()
    for key in sorted(reference.keys() | gold.keys()):
        store, _, day = key
        report.checked += 1
        if key in gold:
            closing, status = gold[key]
        else:
            # A missing row has no status. It is a known problem only if the store has a gap.
            known = any(s == store and start <= day for s, start in gaps)
            closing, status = None, "suspect" if known else "verified"
        report.verified += status == "verified"
        if closing != reference.get(key):
            if status == "verified":
                report.silent_errors.append(key)
            else:
                report.flagged_errors += 1
    return report
