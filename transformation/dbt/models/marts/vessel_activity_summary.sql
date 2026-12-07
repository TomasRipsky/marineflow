{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'date_day', 'data_type': 'date'},
    cluster_by=['mmsi', 'flag_country']
) }}

with steps as (
    select *
    from {{ ref('int_position_steps') }}
    {% if is_incremental() %}
    where event_date >= {{ incremental_cutoff_date('date_day') }}
    {% endif %}
),

region_counts as (
    select mmsi, event_date, ocean_region, count(*) as positions
    from steps
    where ocean_region is not null
    group by mmsi, event_date, ocean_region
),

primary_region as (
    select mmsi, event_date, ocean_region as primary_ocean_region
    from region_counts
    qualify row_number() over (partition by mmsi, event_date order by positions desc, ocean_region) = 1
),

daily as (
    select
        mmsi,
        event_date                                                         as date_day,
        {{ latest_non_null('vessel_name') }}                               as vessel_name,
        {{ latest_non_null('flag_country') }}                              as flag_country,
        {{ latest_non_null('vessel_type_normalized') }}                    as vessel_type,

        count(*)                                                           as position_count,
        count(distinct port_id)                                            as distinct_ports_visited,
        countif(is_in_port_zone)                                           as positions_in_port,
        countif(not coalesce(is_in_port_zone, false))                      as positions_at_sea,

        min(event_timestamp)                                               as first_seen,
        max(event_timestamp)                                               as last_seen,
        timestamp_diff(max(event_timestamp), min(event_timestamp), minute) as active_minutes,

        round(avg(speed_over_ground), 2)                                   as avg_speed_knots,
        round(max(speed_over_ground), 2)                                   as max_speed_knots,
        round(avg(if(speed_over_ground > 0.5, speed_over_ground, null)), 2) as avg_underway_speed_knots,
        countif(speed_over_ground < 0.5)                                   as positions_stationary,

        -- not distance sailed on this day: a step over a silence the pipeline did not see (gap_observed false: our
        -- own outage, or the previous ping from an earlier run; 2.0M km on 2026-12-07), and any step faster than
        -- position_jump_knots, also the ones too short to be flagged as jumps (pings under min_ping_interval_seconds)
        round(coalesce(sum(if(is_position_jump or not gap_observed
                              or coalesce(calculated_speed_knots, 0) > {{ var('position_jump_knots') }}, 0, distance_m)), 0)
              / 1000.0, 2)                                                 as estimated_distance_km,
        countif(is_position_jump)                                          as position_jumps,

        round(avg(speed_change_knots), 3)                                  as avg_speed_change_knots,
        round(max(speed_change_knots), 3)                                  as max_speed_change_knots,
        round(avg(heading_change_degrees), 3)                              as avg_heading_change,
        round(max(heading_change_degrees), 3)                              as max_heading_change,
        countif(seconds_since_prev >= {{ var('min_ping_interval_seconds') }}
            and speed_change_knots >= {{ var('sudden_speed_change_knots') }}) as sudden_speed_changes,
        countif(course_change_degrees > {{ var('sharp_turn_degrees') }}
                and is_measurable_step
                and speed_over_ground >= {{ var('sharp_turn_min_sog_knots') }}
                and not coalesce(is_in_port_zone, false))                 as sharp_turns,

        countif(seconds_since_prev > 30 * 60 and gap_observed)             as ais_gaps_30min,
        countif(seconds_since_prev >= {{ var('ais_gap_minutes') }} * 60 and gap_observed) as ais_gaps,
        max(if(gap_observed, div(seconds_since_prev, 60), null))           as max_ais_gap_minutes,

        {{ latest_non_null('port_name') }}                                 as last_known_port,
        {{ latest_non_null('destination_clean') }}                         as declared_destination,
        {{ latest_non_null('latitude') }}                                  as last_latitude,
        {{ latest_non_null('longitude') }}                                 as last_longitude,

        {{ latest_non_null('_source_system') }}                            as source_system,
        {{ latest_non_null('_pipeline_version') }}                         as pipeline_version
    from steps
    group by mmsi, event_date
)

select
    d.*,
    r.primary_ocean_region,
    current_timestamp() as gold_processed_at
from daily d
left join primary_region r on r.mmsi = d.mmsi and r.event_date = d.date_day
