{#
    First date an incremental run recomputes, as a date literal: the latest date already in the model's own table,
    minus a lookback. It is resolved before the query runs because BigQuery does not prune partitions on a filter that
    holds a subquery, and the Silver external tables would then be read in full.

    The coalesce matters: while the table is empty max() is NULL, `>= NULL` keeps no rows, and a first run that found
    nothing would leave the table empty for ever.

    Unit tests set the var `incremental_cutoff_override` instead of querying a table that does not exist.
#}
{% macro incremental_cutoff_date(date_column, lookback_days=var('incremental_reprocess_days')) -%}
    {%- if var('incremental_cutoff_override', none) is not none -%}
        date '{{ var('incremental_cutoff_override') }}'
    {%- elif execute and is_incremental() -%}
        {%- set query -%}
            select date_sub(coalesce(max({{ date_column }}), date '1970-01-01'), interval {{ lookback_days }} day)
            from {{ this }}
        {%- endset -%}
        date '{{ run_query(query).columns[0].values()[0] }}'
    {%- else -%}
        date '1970-01-01'
    {%- endif -%}
{%- endmacro %}
