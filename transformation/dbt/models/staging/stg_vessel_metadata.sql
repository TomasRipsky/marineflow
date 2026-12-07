-- Recency is the AIS message time (event_timestamp); rows written before Silver carried it fall back to
-- their processing_timestamp. Class B static data comes in two messages (part A: name; part B: type and
-- call sign), so name, call sign and type are each the latest NON-NULL value of the vessel, not the
-- latest row's.
--
-- Until `run.py init` has added event_timestamp to the Silver Delta table (and BigQuery shows it), the column
-- is absent from the source; it is then read as null so the model keeps building. Unit tests set the var
-- `metadata_event_time_present` instead of looking at the warehouse.
{%- set present = var('metadata_event_time_present', none) -%}
{%- if present is none -%}
    {%- set present = not execute or 'event_timestamp' in (
        adapter.get_columns_in_relation(source('silver', 'vessel_metadata')) | map(attribute='name') | map('lower') | list) -%}
{%- endif %}

with metadata as (
    select
        mmsi,
        vessel_name,
        vessel_type_normalized,
        imo_number,
        callsign,
        destination_clean,
        draught,
        dq_flags,
        processing_timestamp,
        {{ 'event_timestamp' if present else 'cast(null as timestamp) as event_timestamp' }},
        _silver_batch_id,
        partition_date,
        coalesce({{ 'event_timestamp' if present else 'cast(null as timestamp)' }}, processing_timestamp) as observed_at
    from {{ source('silver', 'vessel_metadata') }}
    where partition_date >= date_sub(current_date(), interval {{ var('metadata_lookback_days') }} day)
      and mmsi is not null
),

latest_known_type as (
    select
        mmsi,
        array_agg(vessel_type_normalized order by observed_at desc, vessel_type_normalized limit 1)[offset(0)]
            as vessel_type_normalized,
        count(distinct vessel_type_normalized) > 1 as has_conflicting_types
    from metadata
    where vessel_type_normalized != 'unknown'
    group by mmsi
),

latest_identity as (
    select
        mmsi,
        array_agg(vessel_name ignore nulls order by observed_at desc, vessel_name limit 1)[safe_offset(0)]
            as vessel_name,
        array_agg(callsign ignore nulls order by observed_at desc, callsign limit 1)[safe_offset(0)]
            as callsign
    from metadata
    group by mmsi
),

ranked as (
    select
        *,
        row_number() over (
            partition by mmsi
            order by
                observed_at desc,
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
    i.vessel_name,
    coalesce(k.vessel_type_normalized, 'unknown') as vessel_type_normalized,
    r.imo_number,
    i.callsign,
    r.destination_clean,
    r.draught,
    r.dq_flags,
    coalesce(k.has_conflicting_types, false) as has_conflicting_types,
    r.processing_timestamp                   as metadata_processed_at,
    r.event_timestamp                        as metadata_event_at,
    r.partition_date
from ranked r
left join latest_known_type k using (mmsi)
left join latest_identity i using (mmsi)
where r.recency_rank = 1
