SELECT store_id, sku, day, count() AS copies
FROM {{ ref('daily_inventory') }}
GROUP BY store_id, sku, day
HAVING copies > 1
