{{ config(order_by='(store_id, sku, occurred_at, seq)') }}

-- The newest trusted version of each business event. Arrival order plays no part.
SELECT store_id, sku, occurred_at, seq, event_id, type, quantity
FROM {{ ref('messages') }}
WHERE NOT is_contradicted
QUALIFY row_number() OVER (
    PARTITION BY store_id, event_id ORDER BY version DESC, seq DESC
) = 1 AND type != 'day_close'
