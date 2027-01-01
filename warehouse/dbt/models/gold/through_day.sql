-- The last day that gold covers, for every store.
SELECT greatest(
    max(toDate(emitted_at)),
    toDate('{{ var("through_day") or "1970-01-01" }}')
) AS day
FROM {{ ref('messages') }}
