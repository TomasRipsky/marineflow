{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'event_date', 'data_type': 'date'},
    cluster_by=['mmsi', 'vessel_type_normalized']
) }}

with steps as (
    select *
    from {{ ref('int_position_steps') }}
    where seconds_since_prev >= {{ var('min_ping_interval_seconds') }}
    {% if is_incremental() %}
      and event_date >= {{ incremental_cutoff_date('event_date') }}
    {% endif %}
),

type_limits as (
    select vessel_type_normalized, max_speed_knots
    from unnest([
        struct('cargo' as vessel_type_normalized, 25.0 as max_speed_knots),
        struct('tanker', 18.0),
        struct('fishing', 15.0),
        struct('passenger', 30.0),
        struct('tug', 14.0),
        struct('special_craft', 20.0),
        struct('sailing_or_pleasure', 20.0),
        struct('high_speed_craft', 50.0),
        struct('wing_in_ground', 100.0),
        struct('other', 35.0),
        struct('unknown', 35.0)
    ])
),

with_limits as (
    select
        s.*,
        coalesce(t.max_speed_knots, 35.0) as type_max_speed,
        s.is_measurable_step and s.calculated_speed_knots > coalesce(t.max_speed_knots, 35.0) as is_over_type_limit,
        s.is_measurable_step
            and lag(s.is_measurable_step) over vessel_steps
            and abs(s.calculated_speed_knots - lag(s.calculated_speed_knots) over vessel_steps)
                >= {{ var('sudden_speed_change_knots') }}                    as is_confirmed_speed_change
    from steps s
    left join type_limits t using (vessel_type_normalized)
    window vessel_steps as (partition by s.mmsi order by s.event_timestamp)
),

classified as (
    select
        *,
        case
            when is_position_jump
                then 'POSITION_JUMP'
            when is_over_type_limit
             and abs(calculated_speed_knots - speed_over_ground) >= {{ var('sudden_speed_change_knots') }}
                then 'SPEED_MISMATCH'
            when is_over_type_limit
                then 'OVER_TYPE_LIMIT'
            when speed_change_knots >= {{ var('sudden_speed_change_knots') }} and is_confirmed_speed_change
                then 'SUDDEN_SPEED_CHANGE'
            when speed_change_knots >= {{ var('sudden_speed_change_knots') }}
                then 'SOG_GLITCH'
        end as anomaly_type
    from with_limits
)

select
    to_hex(md5(concat(mmsi, cast(event_timestamp as string)))) as anomaly_id,
    mmsi,
    vessel_name,
    vessel_type_normalized,
    flag_country,
    ocean_region,
    port_country,
    event_timestamp,
    event_date,
    seconds_since_prev,
    distance_m,
    speed_over_ground                                           as reported_sog,
    calculated_speed_knots,
    speed_change_knots,
    type_max_speed,
    round(calculated_speed_knots - type_max_speed, 2)           as speed_delta_knots,
    greatest(coalesce(calculated_speed_knots, 0) - type_max_speed, 0) as speed_excess_knots,
    latitude,
    longitude,
    anomaly_type
from classified
where anomaly_type is not null
