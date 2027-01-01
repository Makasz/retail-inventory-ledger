-- Once counted, stock changes only through receipts, sales and recorded adjustments.
SELECT today.store_id, today.sku, today.day
FROM {{ ref('daily_inventory') }} AS today
INNER JOIN {{ ref('daily_inventory') }} AS yesterday
    ON yesterday.store_id = today.store_id
    AND yesterday.sku = today.sku
    AND yesterday.day = today.day - 1
WHERE yesterday.has_baseline
  AND today.closing != yesterday.closing + today.received - today.sold + today.adjusted
