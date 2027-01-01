"""Each rule on its own, in scenarios small enough to check by hand."""

import json

import pytest
from helpers import SKU, STORE, gold, ledger_of, message

from retail_ledger.ledger import BatchConflict, Ledger

COUNT = message(1, "count", 10, "01T08:00")
SALE = message(2, "sale", 3, "01T09:00")
CLOSE = message(3, "day_close", 0, "01T20:00")


def test_count_anchors_the_balance_and_movements_follow():
    assert gold(ledger_of([COUNT, SALE, CLOSE])) == {"01": (7, "verified")}


def test_duplicates_within_and_across_batches_count_once():
    assert gold(ledger_of([COUNT, SALE, SALE, CLOSE], [SALE])) == {"01": (7, "verified")}


def test_arrival_order_is_irrelevant():
    assert gold(ledger_of([CLOSE], [SALE], [COUNT])) == {"01": (7, "verified")}


def test_reingesting_a_batch_is_a_no_op():
    ledger = ledger_of([COUNT, SALE, CLOSE])
    assert ledger.ingest("b0", [COUNT, SALE, CLOSE], "2026-01-09T02:00:00") is False
    assert ledger.db.execute("SELECT COUNT(*) FROM bronze_messages").fetchone() == (3,)


def test_reusing_a_batch_id_for_other_content_is_refused():
    with pytest.raises(BatchConflict):
        ledger_of([COUNT]).ingest("b0", [SALE], "2026-01-09T02:00:00")


def test_correction_replaces_the_original_even_if_it_arrives_first():
    correction = message(3, "sale", 1, "01T09:00", event_id="e2", version=2)
    close = message(4, "day_close", 0, "01T20:00")
    assert gold(ledger_of([correction], [COUNT, SALE, close])) == {"01": (9, "verified")}


def test_shrinkage_is_the_count_minus_the_expected_stock():
    recount = message(3, "count", 5, "01T19:00")
    ledger = ledger_of([COUNT, SALE, recount, message(4, "day_close", 0, "01T20:00")])
    row = ledger.db.execute("SELECT adjusted, closing FROM gold_daily_inventory").fetchone()
    assert row == (-2, 5)


def test_missing_message_makes_the_day_suspect_until_it_arrives():
    ledger = ledger_of([COUNT, CLOSE])
    assert gold(ledger) == {"01": (10, "suspect")}
    ledger.ingest("late", [SALE], "2026-01-04T02:00:00")
    ledger.process()
    assert gold(ledger) == {"01": (7, "verified")}


def test_suspicion_carries_forward_until_the_next_count():
    day_two = [message(4, "sale", 1, "02T09:00"), message(5, "day_close", 0, "02T20:00")]
    day_three = [message(6, "count", 6, "03T09:00"), message(7, "day_close", 0, "03T20:00")]
    assert gold(ledger_of([COUNT, CLOSE], day_two, day_three)) == {
        "01": (10, "suspect"),
        "02": (9, "suspect"),
        "03": (6, "verified"),
    }


def test_gap_across_midnight_makes_both_days_suspect():
    day_two = [message(4, "sale", 1, "02T09:00"), message(5, "day_close", 0, "02T20:00")]
    assert gold(ledger_of([COUNT, *day_two])) == {"01": (10, "suspect"), "02": (9, "suspect")}


def test_store_that_did_not_close_the_day_is_suspect():
    ledger = ledger_of([COUNT, SALE, CLOSE])
    ledger.process(through_day="2026-01-02")
    assert gold(ledger) == {"01": (7, "verified"), "02": (7, "suspect")}


def test_balance_without_any_count_is_suspect():
    receipt = message(1, "receipt", 5, "01T09:00")
    ledger = ledger_of([receipt, message(2, "day_close", 0, "01T20:00")])
    assert gold(ledger) == {"01": (5, "suspect")}
    assert ledger.on_hand(STORE, SKU, "2026-01-01T23:00:00") is None


def test_contradicting_payloads_are_both_distrusted():
    ledger = ledger_of([COUNT, SALE, CLOSE], [message(2, "sale", 4, "01T09:00")])
    assert gold(ledger) == {"01": (10, "suspect")}


def test_contradiction_between_different_events_recomputes_both():
    other = message(2, "sale", 4, "02T09:00", event_id="other")
    ledger = ledger_of([COUNT, SALE, CLOSE], [other])
    assert gold(ledger)["01"] == (10, "suspect")


def test_old_schema_is_equivalent():
    old = json.loads(SALE)
    old["schema_version"] = 1
    old["qty"] = old.pop("quantity")
    assert gold(ledger_of([COUNT, json.dumps(old), SALE, CLOSE])) == {"01": (7, "verified")}


@pytest.mark.parametrize(
    ("payload", "reason"),
    [
        ('{"schema_version": 2, "sto', "malformed_json"),
        ("[]", "malformed_json"),
        (message(2, "sale", 3, "01T09:00", schema_version=3), "unsupported_schema"),
        (message(2, "refund", 3, "01T09:00"), "unknown_type"),
        (message(2, "sale", -3, "01T09:00"), "invalid_quantity"),
        (message(2, "sale", 3, "01T09:00", sku=""), "invalid_sku"),
        (message(2, "sale", 3, "01T09:00", occurred_at="01/01/2026"), "invalid_occurred_at"),
        (
            message(2, "sale", 3, "01T09:00", occurred_at="2026-01-01T10:00:00"),
            "occurred_after_emitted",
        ),
        (
            message(2, "sale", 3, "02T09:00", occurred_at="2026-01-01T10:00:00"),
            "cross_day_message",
        ),
        # Each of these once stopped the pipeline for every store, or was read two ways.
        ("[" * 200_000, "malformed_json"),
        ('{"schema_version": ' + "9" * 5_000 + "}", "malformed_json"),
        (message(2, "sale", 3, "01T09:00", note=float("nan")), "malformed_json"),
        (message(2, "sale", 3, "01T09:00")[:-1] + ', "quantity": 1}', "repeated_field"),
        (message(2, "sale", 3, "01T09:00", schema_version=True), "unsupported_schema"),
        (message(2, "sale", 10**20, "01T09:00"), "malformed_json"),
        (message(2, "sale", 2**31, "01T09:00"), "invalid_quantity"),
        (message(2, "sale", 3, "01T09:00", sku="\ud800"), "malformed_json"),
        (message(2, "sale", 3, "01T09:00", occurred_at="2026-1-1T09:00:00"), "invalid_occurred_at"),
        (
            message(2, "sale", 3, "01T09:00", occurred_at="1026-01-01T09:00:00"),
            "invalid_occurred_at",
        ),
        (
            message(2, "sale", 3, "01T09:00", occurred_at="2026-02-30T09:00:00"),
            "invalid_occurred_at",
        ),
    ],
)
def test_bad_payload_is_quarantined_and_leaves_the_balance_suspect(payload, reason):
    ledger = ledger_of([COUNT, payload, CLOSE])
    assert ledger.db.execute("SELECT reason FROM quarantine").fetchall() == [(reason,)]
    assert gold(ledger) == {"01": (10, "suspect")}


def test_point_in_time_by_event_time_and_by_knowledge():
    ledger = ledger_of([COUNT, CLOSE], [SALE])
    noon, before_sale = "2026-01-01T12:00:00", "2026-01-01T08:30:00"
    assert ledger.on_hand(STORE, SKU, before_sale) == 10
    assert ledger.on_hand(STORE, SKU, noon) == 7
    # The sale arrived on the second night: a report run before then said 10.
    assert ledger.on_hand(STORE, SKU, noon, known_at="2026-01-02T12:00:00") == 10


def test_crash_between_silver_and_gold_changes_nothing_and_can_be_retried(monkeypatch):
    ledger = ledger_of([COUNT, CLOSE])
    before = ledger.snapshot()
    ledger.ingest("late", [SALE], "2026-01-04T02:00:00")

    with monkeypatch.context() as patch:
        patch.setattr(Ledger, "_refresh_gold", lambda *_: (_ for _ in ()).throw(OSError("crash")))
        with pytest.raises(OSError, match="crash"):
            ledger.process()
    assert ledger.snapshot() == before
    assert ledger.db.execute("SELECT COUNT(*) FROM silver_messages").fetchone() == (2,)

    ledger.process()
    assert gold(ledger) == {"01": (7, "verified")}


def test_state_survives_reopening_the_database(tmp_path):
    path = str(tmp_path / "ledger.db")
    first = Ledger(path)
    first.ingest("b0", [COUNT, CLOSE], "2026-01-02T02:00:00")
    first.process()
    first.close()
    second = Ledger(path)
    second.ingest("b1", [SALE], "2026-01-03T02:00:00")
    second.process()
    assert gold(second) == {"01": (7, "verified")}
