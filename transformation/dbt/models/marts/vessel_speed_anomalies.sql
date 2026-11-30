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
        {%- for category, limit in var('vessel_type_speed_limits').items() %}
        struct('{{ category }}' as vessel_type_normalized, {{ limit }} as max_speed_knots){{ ',' if not loop.last }}
        {%- endfor %}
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
),

-- Episodes (gaps and islands): consecutive anomalous steps of the same vessel and type are one episode. A step of
-- another type, a normal measurable step, or a silence over speed_episode_break_minutes starts a new one; steps too
-- short to measure and with no anomaly are skipped. An incremental run starts new episodes at its first day, so an
-- episode crossing the reprocessed boundary is split in two.
island_steps as (
    select
        *,
        coalesce(
            anomaly_type is distinct from lag(anomaly_type) over vessel_track
            or timestamp_diff(event_timestamp, lag(event_timestamp) over vessel_track, second)
               > {{ var('speed_episode_break_minutes') }} * 60,
            true
        ) as is_episode_start
    from classified
    where is_measurable_step or anomaly_type is not null
    window vessel_track as (partition by mmsi order by event_timestamp)
),

episodes as (
    select
        *,
        last_value(if(is_episode_start, event_timestamp, null) ignore nulls) over (
            partition by mmsi order by event_timestamp rows between unbounded preceding and current row
        ) as episode_start
    from island_steps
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
    anomaly_type,
    to_hex(md5(concat(mmsi, anomaly_type, cast(episode_start as string)))) as episode_id,
    episode_start
from episodes
where anomaly_type is not null
