{{ config(order_by='(store_id, seq)') }}

-- One row per distinct message. Two rows with the same store and seq contradict each other,
-- and both are kept as evidence.
SELECT
    store_id,
    toUInt32(seq) AS seq,
    event_id,
    toUInt32(version) AS version,
    type,
    sku,
    toInt64(quantity) AS quantity,
    assumeNotNull(occurred_at) AS occurred_at,
    assumeNotNull(emitted_at) AS emitted_at,
    min(received_at) AS first_received_at,
    count() AS copies,
    count() OVER (PARTITION BY store_id, seq) > 1 AS is_contradicted
FROM {{ ref('parsed_messages') }}
WHERE violation = ''
GROUP BY store_id, seq, event_id, version, type, sku, quantity, occurred_at, emitted_at
