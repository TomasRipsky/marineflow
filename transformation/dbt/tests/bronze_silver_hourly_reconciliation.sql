{{ config(severity='warn') }}

-- Closed hours of the last day where Silver and Bronze row counts differ by more than dq_max_bronze_silver_diff_pct.
-- The current hour is still being written, so it is left out.

with bronze as (
    select timestamp_add(timestamp(partition_date), interval partition_hour hour) as hour, count(*) as bronze_rows
    from {{ source('bronze', 'vessel_positions_raw') }}
    where partition_date >= date_sub(current_date(), interval 1 day)
    group by hour
),

silver as (
    select timestamp_trunc(event_timestamp, hour) as hour, count(*) as silver_rows
    from {{ source('silver', 'vessel_positions_clean') }}
    where partition_date >= date_sub(current_date(), interval 1 day)
    group by hour
)

select
    hour,
    coalesce(bronze_rows, 0) as bronze_rows,
    coalesce(silver_rows, 0) as silver_rows,
    round(100 * safe_divide(abs(coalesce(bronze_rows, 0) - coalesce(silver_rows, 0)), bronze_rows), 3) as diff_pct
from bronze
full join silver using (hour)
where hour >= timestamp_sub(timestamp_trunc(current_timestamp(), hour), interval 24 hour)
  and hour <  timestamp_trunc(current_timestamp(), hour)
  and coalesce(
      100 * safe_divide(abs(coalesce(bronze_rows, 0) - coalesce(silver_rows, 0)), bronze_rows),
      100
  ) > {{ var('dq_max_bronze_silver_diff_pct') }}
