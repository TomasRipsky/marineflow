-- depends_on: {{ ref('int_vessel_last_ping_daily') }}
{{ config(
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'event_date', 'data_type': 'date'},
    cluster_by=['mmsi']
) }}

{% set first_date = incremental_cutoff_date('event_date') %}

-- Port columns come from the World Port Index (int_position_ports), not from Silver's 15 port boxes.
with positions as (
    select
        s.mmsi,
        s.vessel_name,
        s.flag_country,
        s.vessel_type_normalized,
        s.latitude,
        s.longitude,
        s.ocean_region,
        pp.port_id,
        pp.port_name,
        pp.port_country,
        pp.harbor_size,
        pp.distance_to_port_km,
        pp.port_id is not null as is_in_port_zone,
        s.speed_over_ground,
        s.course_over_ground,
        s.heading,
        s.navigational_status,
        s.destination_clean,
        s.dq_flags,
        s.event_timestamp,
        s.partition_date as event_date,
        s._source_system,
        s._pipeline_version
    from {{ ref('stg_vessel_positions') }} s
    left join (
        select mmsi, event_timestamp, port_id, port_name, port_country, harbor_size, distance_to_port_km
        from {{ ref('int_position_ports') }}
        {% if is_incremental() %}
        where event_date >= {{ first_date }}
        {% endif %}
    ) pp using (mmsi, event_timestamp)
    {% if is_incremental() %}
    where s.partition_date >= {{ first_date }}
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

bounded as (
    select
        mmsi,
        event_timestamp,
        is_seed,
        if(within_lookback, prev_event_timestamp, null)    as prev_event_timestamp,
        if(within_lookback, prev_latitude, null)           as prev_latitude,
        if(within_lookback, prev_longitude, null)          as prev_longitude,
        if(within_lookback, prev_speed_over_ground, null)  as prev_speed_over_ground,
        if(within_lookback, prev_course_over_ground, null) as prev_course_over_ground,
        if(within_lookback, prev_heading, null)            as prev_heading,
        if(within_lookback, prev_port_name, null)          as prev_port_name
    from (
        select
            *,
            timestamp_diff(event_timestamp, prev_event_timestamp, second)
                <= {{ var('prev_ping_lookback_days') }} * 86400 as within_lookback
        from with_previous
    )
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
    join bounded w using (mmsi, event_timestamp)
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
),

long_silences as (
    select mmsi, event_timestamp, prev_event_timestamp
    from classified
    where seconds_since_prev >= {{ var('ais_gap_minutes') }} * 60
),

silence_coverage as (
    select
        s.mmsi,
        s.event_timestamp,
        countif(h.is_covered) = timestamp_diff(
            timestamp_trunc(s.event_timestamp, hour), timestamp_trunc(s.prev_event_timestamp, hour), hour
        ) + 1 as gap_observed
    from long_silences s
    left join {{ ref('int_ingestion_hours') }} h
      on h.hour between timestamp_trunc(s.prev_event_timestamp, hour) and timestamp_trunc(s.event_timestamp, hour)
    group by s.mmsi, s.event_timestamp, s.prev_event_timestamp
)

select
    to_hex(md5(concat(c.mmsi, cast(c.event_timestamp as string)))) as position_id,
    c.*,
    c.is_measurable_step and c.calculated_speed_knots > {{ var('position_jump_knots') }} as is_position_jump,
    coalesce(sc.gap_observed, true) as gap_observed
from classified c
left join silence_coverage sc using (mmsi, event_timestamp)
