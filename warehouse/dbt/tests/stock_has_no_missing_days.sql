-- From a SKU's first event to the last day, every day has a row.
SELECT store_id, sku, count() AS found, (SELECT day FROM {{ ref('through_day') }}) - min(day) + 1 AS expected
FROM {{ ref('daily_inventory') }}
GROUP BY store_id, sku
HAVING found != expected
