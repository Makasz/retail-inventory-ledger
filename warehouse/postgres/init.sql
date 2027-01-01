-- The receiving service writes each batch here in one transaction. Rows are never changed.
CREATE TABLE inbox (
    batch_id    TEXT NOT NULL,
    position    INTEGER NOT NULL,
    received_at TIMESTAMP(0) NOT NULL,
    payload     TEXT NOT NULL,
    PRIMARY KEY (batch_id, position)
);
