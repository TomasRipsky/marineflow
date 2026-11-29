{{ config(severity='warn') }}

-- The last closed hour of Silver positions compared with the average of the 24 closed hours before it. Fails when it
-- falls outside [dq_volume_min_ratio, dq_volume_max_ratio] times that average (a stalled job or a replay burst).

with hourly as (
    select timestamp_trunc(event_timestamp, hour) as hour, count(*) as positions
    from {{ source('silver', 'vessel_positions_clean') }}
    where partition_date >= date_sub(current_date(), interval 2 day)
      and event_timestamp >= timestamp_sub(timestamp_trunc(current_timestamp(), hour), interval 25 hour)
      and event_timestamp <  timestamp_trunc(current_timestamp(), hour)
    group by hour
),

last_hour as (
    select positions
    from hourly
    where hour = timestamp_sub(timestamp_trunc(current_timestamp(), hour), interval 1 hour)
),

trailing as (
    select avg(positions) as avg_positions
    from hourly
    where hour < timestamp_sub(timestamp_trunc(current_timestamp(), hour), interval 1 hour)
)

select
    coalesce(l.positions, 0)                          as last_hour_positions,
    t.avg_positions                                   as trailing_avg_positions,
    safe_divide(coalesce(l.positions, 0), t.avg_positions) as ratio
from trailing t
left join last_hour l on true
where t.avg_positions > 0
  and safe_divide(coalesce(l.positions, 0), t.avg_positions)
      not between {{ var('dq_volume_min_ratio') }} and {{ var('dq_volume_max_ratio') }}
