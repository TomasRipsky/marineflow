with metadata as (
    select *
    from {{ source('silver', 'vessel_metadata') }}
    where partition_date >= date_sub(current_date(), interval {{ var('metadata_lookback_days') }} day)
      and mmsi is not null
),

latest_known_type as (
    select
        mmsi,
        array_agg(vessel_type_normalized order by processing_timestamp desc, vessel_type_normalized limit 1)[offset(0)]
            as vessel_type_normalized,
        count(distinct vessel_type_normalized) > 1 as has_conflicting_types
    from metadata
    where vessel_type_normalized != 'unknown'
    group by mmsi
),

ranked as (
    select
        *,
        row_number() over (
            partition by mmsi
            order by
                processing_timestamp desc,
                if(vessel_type_normalized = 'unknown', 1, 0),
                vessel_type_normalized,
                imo_number,
                callsign,
                destination_clean,
                _silver_batch_id
        ) as recency_rank
    from metadata
)

select
    r.mmsi,
    r.vessel_name,
    coalesce(k.vessel_type_normalized, 'unknown') as vessel_type_normalized,
    r.imo_number,
    r.callsign,
    r.destination_clean,
    r.draught,
    r.dq_flags,
    coalesce(k.has_conflicting_types, false) as has_conflicting_types,
    r.processing_timestamp                   as metadata_processed_at,
    r.partition_date
from ranked r
left join latest_known_type k using (mmsi)
where r.recency_rank = 1
