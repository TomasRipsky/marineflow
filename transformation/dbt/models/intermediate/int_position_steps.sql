{{ config(
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'event_date', 'data_type': 'date'},
    cluster_by=['mmsi']
) }}

{% set first_date = incremental_cutoff_date('event_date') %}

with positions as (
    select
        mmsi,
        vessel_name,
        flag_country,
        vessel_type_normalized,
        latitude,
        longitude,
        ocean_region,
        port_name,
        port_country,
        is_in_port_zone,
        speed_over_ground,
        course_over_ground,
        heading,
        navigational_status,
        destination_clean,
        dq_flags,
        event_timestamp,
        partition_date as event_date,
        _source_system,
        _pipeline_version
    from {{ ref('stg_vessel_positions') }}
    {% if is_incremental() %}
    where partition_date >= {{ first_date }}
    {% endif %}
),

pings as (
    select mmsi, event_timestamp, latitude, longitude, speed_over_ground, course_over_ground, heading, port_name, false as is_seed
    from positions
    {% if is_incremental() %}
    union all
    select
        mmsi,
        ping.event_timestamp,
        ping.latitude,
        ping.longitude,
        ping.speed_over_ground,
        ping.course_over_ground,
        ping.heading,
        ping.port_name,
        true as is_seed
    from (
        select mmsi, array_agg(last_ping order by event_date desc limit 1)[offset(0)] as ping
        from {{ ref('int_vessel_last_ping_daily') }}
        where event_date <  {{ first_date }}
          and event_date >= date_sub({{ first_date }}, interval {{ var('prev_ping_lookback_days') }} day)
        group by mmsi
    )
    {% endif %}
),

with_previous as (
    select
        mmsi,
        event_timestamp,
        is_seed,
        lag(event_timestamp)   over vessel_track as prev_event_timestamp,
        lag(latitude)          over vessel_track as prev_latitude,
        lag(longitude)         over vessel_track as prev_longitude,
        lag(speed_over_ground) over vessel_track as prev_speed_over_ground,
        lag(course_over_ground) over vessel_track as prev_course_over_ground,
        lag(heading)           over vessel_track as prev_heading,
        lag(port_name)         over vessel_track as prev_port_name
    from pings
    window vessel_track as (partition by mmsi order by event_timestamp)
),

measured as (
    select
        p.*,
        w.prev_event_timestamp,
        w.prev_latitude,
        w.prev_longitude,
        w.prev_port_name,
        timestamp_diff(p.event_timestamp, w.prev_event_timestamp, second)                as seconds_since_prev,
        st_distance(
            st_geogpoint(w.prev_longitude, w.prev_latitude),
            st_geogpoint(p.longitude, p.latitude)
        )                                                                                 as distance_m,
        abs(p.speed_over_ground - w.prev_speed_over_ground)                               as speed_change_knots,
        {{ angle_difference('p.heading', 'w.prev_heading') }}                             as heading_change_degrees,
        {{ angle_difference('p.course_over_ground', 'w.prev_course_over_ground') }}       as course_change_degrees
    from positions p
    join with_previous w using (mmsi, event_timestamp)
    where not w.is_seed
),

classified as (
    select
        *,
        safe_divide(distance_m / 1852.0, seconds_since_prev / 3600.0) as calculated_speed_knots,
        coalesce(
            seconds_since_prev >= {{ var('min_ping_interval_seconds') }}
            and distance_m >= {{ var('min_jump_distance_m') }},
            false
        ) as is_measurable_step
    from measured
)

select
    to_hex(md5(concat(mmsi, cast(event_timestamp as string)))) as position_id,
    *,
    is_measurable_step and calculated_speed_knots > {{ var('position_jump_knots') }} as is_position_jump
from classified
