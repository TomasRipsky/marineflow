{{ config(
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'event_date', 'data_type': 'date'}
) }}

select
    partition_date                       as event_date,
    timestamp_trunc(event_timestamp, hour) as hour,
    count(*)                             as positions,
    count(distinct mmsi)                 as vessels,
    count(*) >= {{ var('coverage_min_positions_per_hour') }} as is_covered
from {{ ref('stg_vessel_positions') }}
{% if is_incremental() %}
where partition_date >= {{ incremental_cutoff_date('event_date') }}
{% endif %}
group by event_date, hour
