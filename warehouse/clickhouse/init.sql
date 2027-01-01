CREATE DATABASE IF NOT EXISTS bronze;

-- Change capture delivers a row at least once. Copies share a key, and FINAL merges them.
CREATE TABLE bronze.inbox (
    batch_id    String,
    position    UInt32,
    received_at DateTime('UTC'),
    payload     String CODEC(ZSTD)
) ENGINE = ReplacingMergeTree ORDER BY (batch_id, position);

-- A message that doesn't fit stops consumption. Skipping it would lose data without a trace.
CREATE TABLE bronze.inbox_queue (
    batch_id    String,
    position    UInt32,
    received_at Int64,
    payload     String
) ENGINE = Kafka
SETTINGS kafka_broker_list = 'redpanda:9092', kafka_topic_list = 'ledger.public.inbox',
         kafka_group_name = 'clickhouse', kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 0;

CREATE MATERIALIZED VIEW bronze.inbox_consumer TO bronze.inbox AS
SELECT batch_id, position, fromUnixTimestamp64Milli(received_at, 'UTC') AS received_at, payload
FROM bronze.inbox_queue;
