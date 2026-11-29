{# Value of `column` on the latest row (by `order_by`) where it is not null, inside a group by. #}
{% macro latest_non_null(column, order_by='event_timestamp') -%}
    array_agg({{ column }} ignore nulls order by {{ order_by }} desc limit 1)[safe_offset(0)]
{%- endmacro %}
