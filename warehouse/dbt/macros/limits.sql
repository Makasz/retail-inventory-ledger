{# Stand-ins for "before any data" and "not resolved yet". The contract keeps real dates between them. #}
{% macro beginning() %}toDate('1970-01-01'){% endmacro %}
{% macro forever() %}toDateTime('2106-01-01 00:00:00', 'UTC'){% endmacro %}
