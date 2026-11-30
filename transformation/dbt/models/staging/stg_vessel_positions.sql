{#
    Readers must filter on partition_date: the dedup window is partitioned by it, so BigQuery pushes that filter
    down to the external table and reads only those Silver partitions.
#}

with positions as (
    select *
    from {{ source('silver', 'vessel_positions_clean') }}
    where mmsi is not null
      and event_timestamp is not null
      and latitude  between -90  and 90
      and longitude between -180 and 180
      and not exists (
          select 1 from unnest(dq_flags) as flag where flag in ('null_island', 'invalid_mmsi')
      )
),

deduplicated as (
    select *
    from positions
    qualify row_number() over (
        partition by partition_date, mmsi, event_timestamp
        order by processing_timestamp desc, _silver_batch_id desc
    ) = 1
)

select
    p.mmsi,
    coalesce(p.vessel_name, m.vessel_name)            as vessel_name,
    p.flag_country,
    coalesce(m.vessel_type_normalized, 'unknown')     as vessel_type_normalized,
    coalesce(m.has_conflicting_types, false)          as has_conflicting_types,

    p.latitude,
    p.longitude,
    p.ocean_region,
    p.port_name,
    p.port_country,
    p.is_in_port_zone,
    p.distance_to_port_km,

    if('implausible_sog' in unnest(p.dq_flags), null, p.speed_over_ground) as speed_over_ground,
    p.course_over_ground,
    p.heading,
    p.navigational_status,
    p.speed_change_knots,
    p.heading_change_degrees,
    p.seconds_since_prev_ping,

    m.destination_clean,
    m.imo_number,
    m.callsign,
    m.draught,

    p.dq_flags,
    p.event_timestamp,
    p.processing_timestamp,
    p.partition_date,
    p.partition_date                         as date_day,
    extract(hour from p.event_timestamp)     as hour_of_day,

    p._source_system,
    p._source_file,
    p._bronze_batch_id,
    p._silver_batch_id,
    p._pipeline_version

from deduplicated p
left join {{ ref('stg_vessel_metadata') }} m using (mmsi)
