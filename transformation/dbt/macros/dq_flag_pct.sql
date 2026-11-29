{# Percentage of the group's rows whose dq_flags array holds `flag`. #}
{% macro dq_flag_pct(flag) -%}
    round(100 * safe_divide(countif('{{ flag }}' in unnest(dq_flags)), count(*)), 3)
{%- endmacro %}
