{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'event_date', 'data_type': 'date'},
    cluster_by=['mmsi', 'flag_country']
) }}

with gaps as (
    select
        to_hex(md5(concat(mmsi, cast(event_timestamp as string))))  as dark_event_id,
        mmsi,
        vessel_name,
        flag_country,
        vessel_type_normalized,
        prev_event_timestamp                                         as signal_lost_at,
        event_timestamp                                              as signal_recovered_at,
        div(seconds_since_prev, 60)                                  as gap_minutes,
        prev_latitude                                                as last_known_lat,
        prev_longitude                                               as last_known_lon,
        latitude                                                     as reappearance_lat,
        longitude                                                    as reappearance_lon,
        ocean_region,
        port_country,
        prev_port_name                                               as last_known_port,
        port_name                                                    as reappearance_port,
        distance_m / 1000.0                                          as displacement_km,
        safe_divide(distance_m / 1852.0, seconds_since_prev / 3600.0) as implied_speed_knots,
        event_date
    from {{ ref('int_position_steps') }}
    where seconds_since_prev >= {{ var('ais_gap_minutes') }} * 60
      and gap_observed
    {% if is_incremental() %}
      and event_date >= {{ incremental_cutoff_date('event_date') }}
    {% endif %}
)

select
    *,
    case
        when gap_minutes > 720 and displacement_km > 100 then 'CRITICAL'
        when gap_minutes > 360 and displacement_km > 50  then 'HIGH'
        else                                                  'MEDIUM'
    end as severity,
    coalesce(last_known_port != reappearance_port, false) as reappeared_in_other_port
from gaps
