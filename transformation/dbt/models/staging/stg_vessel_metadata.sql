with metadata as (
    select *
    from {{ source('silver', 'vessel_metadata') }}
    where partition_date >= date_sub(current_date(), interval {{ var('metadata_lookback_days') }} day)
      and mmsi is not null
),

ranked as (
    select
        *,
        count(distinct vessel_type_normalized) over (partition by mmsi) as distinct_vessel_types,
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
    mmsi,
    vessel_name,
    vessel_type_normalized,
    imo_number,
    callsign,
    destination_clean,
    draught,
    dq_flags,
    distinct_vessel_types > 1 as has_conflicting_types,
    processing_timestamp      as metadata_processed_at,
    partition_date
from ranked
where recency_rank = 1
