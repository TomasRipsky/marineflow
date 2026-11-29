{# Smallest angle between two bearings in degrees, 0-180. Null when either is null. #}
{% macro angle_difference(a, b) -%}
    least(mod(abs({{ a }} - {{ b }}), 360), 360 - mod(abs({{ a }} - {{ b }}), 360))
{%- endmacro %}
