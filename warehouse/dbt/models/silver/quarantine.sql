{{ config(materialized='view') }}

SELECT batch_id, position, received_at, violation AS reason, payload
FROM {{ ref('parsed_messages') }}
WHERE violation != ''
