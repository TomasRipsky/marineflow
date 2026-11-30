{# Smallest angle between two bearings in degrees, 0-180, for integer or decimal bearings. Null when either is null. #}
{% macro angle_difference(a, b) -%}
    {%- set d = "abs(" ~ a ~ " - " ~ b ~ ")" -%}
    {%- set wrapped = "(" ~ d ~ " - 360 * floor(" ~ d ~ " / 360))" -%}
    least({{ wrapped }}, 360 - {{ wrapped }})
{%- endmacro %}
