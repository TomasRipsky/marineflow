{{ config(
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'event_date', 'data_type': 'date'},
    cluster_by=['mmsi']
) }}

select
    mmsi,
    partition_date as event_date,
    array_agg(
        struct(event_timestamp, latitude, longitude, speed_over_ground, course_over_ground, heading, port_name)
        order by event_timestamp desc limit 1
    )[offset(0)] as last_ping
from {{ ref('stg_vessel_positions') }}
{% if is_incremental() %}
where partition_date >= {{ incremental_cutoff_date('event_date') }}
{% endif %}
group by mmsi, partition_date
