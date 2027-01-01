{{ config(order_by='(store_id, affects_from)') }}

-- Missing sequence numbers, and the period that a missing message could have changed.
-- It was emitted between its neighbours, so it changes nothing before the day of the previous
-- one, and nothing once stock is counted after the next one.
WITH
trusted AS (
    SELECT
        store_id, seq, emitted_at,
        -- The first day that the message after this one can belong to.
        if(type = 'day_close', toDate(emitted_at) + 1, toDate(emitted_at)) AS next_day,
        type = 'day_close' AS closes_day
    FROM {{ ref('messages') }}
    WHERE NOT is_contradicted
),
between_messages AS (
    SELECT
        store_id, seq, emitted_at,
        lagInFrame(seq, 1, 0) OVER previous AS previous_seq,
        lagInFrame(next_day, 1, {{ beginning() }}) OVER previous AS affects_from
    FROM trusted
    WINDOW previous AS (
        PARTITION BY store_id ORDER BY seq ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
    )
),
-- A store that hasn't closed the last day may have more messages on the way.
unfinished AS (
    SELECT store_id, argMax(next_day, seq) AS affects_from
    FROM trusted
    GROUP BY store_id
    HAVING argMaxIf(toDate(emitted_at), seq, closes_day) < (SELECT day FROM {{ ref('through_day') }})
)
SELECT DISTINCT store_id, affects_from, emitted_at AS resolved_from
FROM between_messages
WHERE seq > previous_seq + 1
UNION ALL
SELECT store_id, affects_from, {{ forever() }} AS resolved_from
FROM unfinished
