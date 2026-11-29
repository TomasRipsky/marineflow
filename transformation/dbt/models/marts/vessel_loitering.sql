{{ config(
    materialized='incremental',
    unique_key='loiter_event_id',
    incremental_strategy='merge',
    partition_by={'field': 'event_date', 'data_type': 'date'},
    cluster_by=['mmsi', 'ocean_region']
) }}

{#
    Incremental runs restart every vessel at the cutoff, except a vessel whose stored session may still be open:
    it restarts at that session's start, so the session is rebuilt with the same start (same id) and merged over
    the stored row instead of being stored again as a second, overlapping session.
#}

{% if is_incremental() %}
    {% set cutoff_date = incremental_cutoff_date('date(window_end)', 0) %}
    {% set cutoff = "timestamp_sub(timestamp(" ~ cutoff_date ~ "), interval " ~ var('loiter_lookback_hours') ~ " hour)" %}
    {% set open_after = "timestamp_sub(" ~ cutoff ~ ", interval " ~ var('loiter_session_break_minutes') ~ " minute)" %}
    {% set scan_from = "date '1970-01-01'" %}
    {% if execute and var('incremental_cutoff_override', none) is none %}
        {% set query %}
            select date(least({{ cutoff }}, coalesce(min(window_start), {{ cutoff }})))
            from {{ this }}
            where window_end >= {{ open_after }}
        {% endset %}
        {% set scan_from = "date '" ~ run_query(query).columns[0].values()[0] ~ "'" %}
    {% endif %}
{% endif %}

with
{% if is_incremental() %}
restart_points as (
    select mmsi, min(window_start) as restart_at
    from {{ this }}
    where window_end >= {{ open_after }}
    group by mmsi
),
{% endif %}

pings as (
    select
        s.mmsi,
        s.vessel_name,
        s.vessel_type_normalized,
        s.flag_country,
        s.ocean_region,
        s.event_timestamp,
        s.event_date,
        s.seconds_since_prev,
        s.speed_over_ground,
        s.heading_change_degrees,
        round(s.latitude,  1) as lat_cell,
        round(s.longitude, 1) as lon_cell,
        s.speed_over_ground between {{ var('loiter_min_sog') }} and {{ var('loiter_max_sog') }}
            -- Anchoring and mooring declared by the vessel itself are excluded. These are the exact labels Silver
            -- writes; a null status is kept (`not in` on a null would drop the row).
            and (s.navigational_status is null or s.navigational_status not in ('at_anchor', 'moored'))
            and coalesce(s.is_in_port_zone, false) = false as is_candidate
    from {{ ref('int_position_steps') }} s
    {% if is_incremental() %}
    left join restart_points r using (mmsi)
    where s.event_date >= {{ scan_from }}
      and s.event_timestamp >= coalesce(r.restart_at, {{ cutoff }})
    {% endif %}
),

session_starts as (
    select
        *,
        is_candidate and (
            not coalesce(lag(is_candidate) over vessel_track, false)
            or lag(lat_cell) over vessel_track != lat_cell
            or lag(lon_cell) over vessel_track != lon_cell
            or seconds_since_prev >= {{ var('loiter_session_break_minutes') }} * 60
        ) as is_session_start
    from pings
    window vessel_track as (partition by mmsi order by event_timestamp)
),

numbered as (
    select
        *,
        countif(is_session_start) over (
            partition by mmsi order by event_timestamp rows between unbounded preceding and current row
        ) as session_number
    from session_starts
),

sessions as (
    select
        mmsi,
        {{ latest_non_null('vessel_name') }}                                as vessel_name,
        {{ latest_non_null('vessel_type_normalized') }}                     as vessel_type_normalized,
        {{ latest_non_null('flag_country') }}                               as flag_country,
        {{ latest_non_null('ocean_region') }}                               as ocean_region,
        any_value(lat_cell)                                                 as lat_cell,
        any_value(lon_cell)                                                 as lon_cell,
        min(event_timestamp)                                                as window_start,
        max(event_timestamp)                                                as window_end,
        count(*)                                                            as position_count,
        timestamp_diff(max(event_timestamp), min(event_timestamp), minute)  as duration_minutes,
        avg(speed_over_ground)                                              as avg_speed_knots,
        -- A high average heading change means the vessel is circling, a sign of active waiting
        avg(heading_change_degrees)                                         as avg_heading_change,
        min(event_date)                                                     as event_date
    from numbered
    where is_candidate
    group by mmsi, session_number
    having duration_minutes >= {{ var('loiter_min_minutes') }}
)

select
    to_hex(md5(concat(mmsi, cast(window_start as string))))       as loiter_event_id,
    mmsi,
    vessel_name,
    vessel_type_normalized,
    flag_country,
    ocean_region,
    lat_cell,
    lon_cell,
    concat(cast(lat_cell as string), '_', cast(lon_cell as string)) as loiter_zone,
    window_start,
    window_end,
    position_count,
    duration_minutes,
    avg_speed_knots,
    avg_heading_change,
    event_date,
    case
        when duration_minutes > 720 and avg_heading_change > 20 then 'HIGH'
        when duration_minutes > 360                             then 'MEDIUM'
        else                                                         'LOW'
    end as risk_level
from sessions
