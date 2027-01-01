{{ config(order_by='(batch_id, position)') }}

-- Applies the producer contract. The first broken rule is the reason for quarantine.
SELECT
    batch_id,
    position,
    received_at,
    payload,
    JSONExtractInt(payload, 'schema_version') AS schema_version,
    JSONExtractString(payload, 'type') AS type,
    JSONExtractString(payload, 'store_id') AS store_id,
    JSONExtractInt(payload, 'seq') AS seq,
    JSONExtractString(payload, 'event_id') AS event_id,
    JSONExtractInt(payload, 'version') AS version,
    if(type = 'day_close', '', JSONExtractString(payload, 'sku')) AS sku,
    if(type = 'day_close', 0,
       JSONExtractInt(payload, if(schema_version = 1, 'qty', 'quantity'))) AS quantity,
    {{ timestamp('occurred_at') }} AS occurred_at,
    {{ timestamp('emitted_at') }} AS emitted_at,
    multiIf(
        NOT isValidJSON(payload) OR JSONType(payload) != 'Object', 'malformed_json',
        length(JSONExtractKeys(payload)) != length(arrayDistinct(JSONExtractKeys(payload))),
            'repeated_field',
        NOT {{ is_integer('schema_version', 1) }} OR schema_version > 2, 'unsupported_schema',
        NOT {{ is_text('type') }}, 'invalid_type',
        type NOT IN ('receipt', 'sale', 'count', 'day_close'), 'unknown_type',
        NOT {{ is_text('store_id') }}, 'invalid_store_id',
        NOT {{ is_integer('seq', 1) }}, 'invalid_seq',
        NOT {{ is_text('event_id') }}, 'invalid_event_id',
        NOT {{ is_integer('version', 1) }}, 'invalid_version',
        type != 'day_close' AND NOT {{ is_text('sku') }}, 'invalid_sku',
        type != 'day_close' AND schema_version = 1 AND NOT {{ is_integer('qty', 0) }}, 'invalid_qty',
        type != 'day_close' AND schema_version = 2 AND NOT {{ is_integer('quantity', 0) }},
            'invalid_quantity',
        NOT {{ is_timestamp('occurred_at') }}, 'invalid_occurred_at',
        NOT {{ is_timestamp('emitted_at') }}, 'invalid_emitted_at',
        occurred_at > emitted_at, 'occurred_after_emitted',
        toDate(occurred_at) != toDate(emitted_at), 'cross_day_message',
        ''
    ) AS violation
FROM {{ source('bronze', 'inbox') }} FINAL
