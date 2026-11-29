{#
    Datasets are named exactly as configured in dbt_project.yml, plus a per-target prefix:
    prod writes to the real datasets, every other target to <target>_<dataset>, so a local run
    never overwrites what the Airflow DAG produces.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ dataset_for_target(custom_schema_name | trim if custom_schema_name is not none else target.schema) }}
{%- endmacro %}

{% macro dataset_for_target(dataset) -%}
    {%- if target.name == 'prod' -%}{{ dataset }}{%- else -%}{{ target.name }}_{{ dataset }}{%- endif -%}
{%- endmacro %}
