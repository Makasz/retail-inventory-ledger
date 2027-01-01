-- Bronze: exactly what arrived, append-only. Everything below can be rebuilt from it.
CREATE TABLE IF NOT EXISTS bronze_batches (
    batch_id     TEXT PRIMARY KEY,
    content_hash TEXT NOT NULL,
    received_at  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS bronze_messages (
    bronze_id INTEGER PRIMARY KEY,
    batch_id  TEXT NOT NULL REFERENCES bronze_batches,
    payload   TEXT NOT NULL
);

-- Silver: validated messages. The hash is part of the key so that two different
-- payloads claiming the same sequence number are both kept, as evidence.
CREATE TABLE IF NOT EXISTS silver_messages (
    store_id     TEXT NOT NULL,
    seq          INTEGER NOT NULL,
    content_hash TEXT NOT NULL,
    event_id     TEXT NOT NULL,
    version      INTEGER NOT NULL,
    type         TEXT NOT NULL,
    sku          TEXT NOT NULL,
    quantity     INTEGER NOT NULL,
    occurred_at  TEXT NOT NULL,
    emitted_at   TEXT NOT NULL,
    received_at  TEXT NOT NULL,
    PRIMARY KEY (store_id, seq, content_hash)
) WITHOUT ROWID;
-- Covering on purpose: without occurred_at, SQLite scans the whole store per lookup.
CREATE INDEX IF NOT EXISTS silver_by_event
    ON silver_messages (store_id, event_id, occurred_at);

CREATE TABLE IF NOT EXISTS quarantine (
    bronze_id INTEGER PRIMARY KEY REFERENCES bronze_messages,
    reason    TEXT NOT NULL
);

-- Gold: one row per store, SKU and day.
CREATE TABLE IF NOT EXISTS gold_daily_inventory (
    store_id     TEXT NOT NULL,
    sku          TEXT NOT NULL,
    day          TEXT NOT NULL,
    received     INTEGER NOT NULL,
    sold         INTEGER NOT NULL,
    adjusted     INTEGER NOT NULL,  -- physical count minus expected stock
    closing      INTEGER NOT NULL,
    has_baseline INTEGER NOT NULL,  -- a physical count has anchored this balance
    status       TEXT NOT NULL DEFAULT 'suspect',
    PRIMARY KEY (store_id, day, sku)
) WITHOUT ROWID;

-- Ranges of messages known to be missing, and the period they can affect.
CREATE TABLE IF NOT EXISTS gold_gaps (
    store_id      TEXT NOT NULL,
    affects_from  TEXT NOT NULL,  -- first day a missing message could change
    resolved_from TEXT NOT NULL,  -- a count at or after this moment supersedes the gap
    PRIMARY KEY (store_id, affects_from, resolved_from)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS pipeline_state (
    id             INTEGER PRIMARY KEY CHECK (id = 1),
    last_bronze_id INTEGER NOT NULL,
    through_day    TEXT NOT NULL
);
INSERT OR IGNORE INTO pipeline_state VALUES (1, 0, '');
