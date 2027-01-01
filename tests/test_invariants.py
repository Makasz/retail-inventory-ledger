"""Properties that must hold for any sequence of faults, checked over many random ones."""

import random

import pytest

from retail_ledger.ledger import Ledger
from retail_ledger.reconcile import reconcile
from retail_ledger.simulate import NO_FAULTS, Batch, Faults, Scenario, deliver, simulate

HARSH = Faults(duplicate=0.2, delay=0.3, lose=0.01, corrupt=0.01, contradict=0.01)
SEEDS = range(25)


def small(seed: int) -> Scenario:
    return simulate(seed, stores=2, skus=6, days=12, sales_per_day=12)


def run(batches: list[Batch], through_day: str) -> Ledger:
    ledger = Ledger()
    for batch in batches:
        ledger.ingest(batch.batch_id, batch.payloads, batch.received_at)
        ledger.process()
    ledger.process(through_day)
    return ledger


@pytest.mark.parametrize("seed", SEEDS)
def test_without_faults_every_balance_is_right_and_verified(seed):
    scenario = small(seed)
    report = reconcile(
        run(deliver(scenario, seed, NO_FAULTS), scenario.through_day), scenario.reference
    )
    assert report.verified == report.checked == len(scenario.reference)
    assert not report.silent_errors


@pytest.mark.parametrize("seed", SEEDS)
def test_no_error_is_ever_silent(seed):
    scenario = small(seed)
    report = reconcile(
        run(deliver(scenario, seed, HARSH), scenario.through_day), scenario.reference
    )
    assert report.silent_errors == []


def test_harsh_faults_do_cause_errors():
    """Guards the test above: it would prove nothing if no balance were ever wrong."""
    flagged = 0
    for seed in SEEDS:
        scenario = small(seed)
        ledger = run(deliver(scenario, seed, HARSH), scenario.through_day)
        flagged += reconcile(ledger, scenario.reference).flagged_errors
    assert flagged > 100


@pytest.mark.parametrize("seed", SEEDS)
def test_duplicates_and_delays_alone_are_fully_repaired(seed):
    scenario = small(seed)
    faults = Faults(duplicate=0.3, delay=0.5, lose=0, corrupt=0, contradict=0)
    report = reconcile(
        run(deliver(scenario, seed, faults), scenario.through_day), scenario.reference
    )
    assert report.verified == report.checked
    assert not report.silent_errors


@pytest.mark.parametrize("seed", SEEDS)
def test_incremental_result_equals_rebuild_and_any_other_arrival_order(seed):
    scenario = small(seed)
    batches = deliver(scenario, seed, HARSH)
    ledger = run(batches, scenario.through_day)
    incremental = ledger.snapshot()

    ledger.rebuild()
    assert ledger.snapshot() == incremental

    random.Random(seed).shuffle(batches)
    assert run(batches, scenario.through_day).snapshot() == incremental


@pytest.mark.parametrize("seed", SEEDS)
def test_gold_agrees_with_the_point_in_time_query(seed):
    """Two separate implementations of the same balance: a Python fold and a SQL query."""
    scenario = small(seed)
    ledger = run(deliver(scenario, seed, HARSH), scenario.through_day)
    rows = ledger.db.execute(
        "SELECT store_id, sku, day, closing FROM gold_daily_inventory WHERE has_baseline"
    ).fetchall()
    for store, sku, day, closing in rows:
        assert ledger.on_hand(store, sku, f"{day}T23:59:59") == closing
