{{ config(order_by='(store_id, day, sku)') }}

WITH
-- A physical count replaces everything before it, so each count starts a new running total.
anchored AS (
    SELECT
        *,
        countIf(type = 'count') OVER (
            PARTITION BY store_id, sku ORDER BY occurred_at, seq
        ) AS counts_so_far
    FROM {{ ref('current_events') }}
),
balances AS (
    SELECT
        *,
        sum(if(type = 'sale', -quantity, quantity)) OVER (
            PARTITION BY store_id, sku, counts_so_far ORDER BY occurred_at, seq
        ) AS balance
    FROM anchored
),
adjustments AS (
    SELECT
        *,
        -- The first count sets the baseline. It says nothing about shrinkage.
        if(type = 'count' AND counts_so_far > 1,
           quantity - lagInFrame(balance) OVER (
               PARTITION BY store_id, sku ORDER BY occurred_at, seq
               ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
           ), 0) AS adjustment
    FROM balances
),
active_days AS (
    SELECT
        store_id, sku, toDate(occurred_at) AS active_day,
        sumIf(quantity, type = 'receipt') AS received,
        sumIf(quantity, type = 'sale') AS sold,
        sum(adjustment) AS adjusted,
        argMax(balance, (occurred_at, seq)) AS closing,
        max(counts_so_far) > 0 AS has_baseline,
        maxIf(occurred_at, type = 'count') AS counted_at
    FROM adjustments
    GROUP BY store_id, sku, active_day
),
-- Each active day's balance holds until the next one.
periods AS (
    SELECT
        *,
        max(counted_at) OVER (PARTITION BY store_id, sku ORDER BY active_day) AS last_count,
        leadInFrame(active_day, 1, assumeNotNull((SELECT day + 1 FROM {{ ref('through_day') }}))) OVER (
            PARTITION BY store_id, sku ORDER BY active_day
            ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING
        ) AS next_active_day
    FROM active_days
),
days AS (
    SELECT
        *,
        active_day + arrayJoin(range(toUInt32(next_active_day - active_day))) AS day
    FROM periods
),
-- For each day from affects_from on, the moment after which a count can be trusted.
open_gaps AS (
    SELECT
        store_id, affects_from,
        max(max(resolved_from)) OVER (PARTITION BY store_id ORDER BY affects_from) AS resolved_from
    FROM {{ ref('gaps') }}
    GROUP BY store_id, affects_from
)
SELECT
    days.store_id AS store_id,
    days.sku AS sku,
    days.day AS day,
    if(day = active_day, received, 0) AS received,
    if(day = active_day, sold, 0) AS sold,
    if(day = active_day, adjusted, 0) AS adjusted,
    closing,
    has_baseline,
    -- Without a gap, resolved_from is 1970 and any count is enough.
    if(has_baseline AND last_count >= open_gaps.resolved_from, 'verified', 'suspect') AS status
FROM days
ASOF LEFT JOIN open_gaps
    ON days.store_id = open_gaps.store_id AND days.day >= open_gaps.affects_from
