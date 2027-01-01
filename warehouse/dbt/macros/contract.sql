{# The producer contract's field rules. Keep in step with src/retail_ledger/contract.py. #}

{# Only values beyond 2^63 are UInt64, and JSONExtractInt would silently read them as 0. #}
{% macro is_integer(field, minimum) -%}
    (JSONType(payload, '{{ field }}') = 'Int64'
     AND JSONExtractInt(payload, '{{ field }}') BETWEEN {{ minimum }} AND 2147483647)
{%- endmacro %}

{# The type has to be checked: JSONExtractString also turns numbers and objects into text. #}
{% macro is_text(field) -%}
    (JSONType(payload, '{{ field }}') = 'String' AND JSONExtractString(payload, '{{ field }}') != '')
{%- endmacro %}

{% macro timestamp(field) -%}
    parseDateTimeOrNull(JSONExtractString(payload, '{{ field }}'), '%Y-%m-%dT%H:%i:%s', 'UTC')
{%- endmacro %}

{# Converting back catches values that were accepted but changed, such as 30 February. #}
{% macro is_timestamp(field) -%}
    (match(JSONExtractString(payload, '{{ field }}'), '^20[0-9]{2}-')
     AND ifNull(
        formatDateTime({{ timestamp(field) }}, '%Y-%m-%dT%H:%i:%s')
        = JSONExtractString(payload, '{{ field }}'), false))
{%- endmacro %}
