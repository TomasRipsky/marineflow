{{ config(
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'event_date', 'data_type': 'date'},
    cluster_by=['mmsi']
) }}

{% set first_date = incremental_cutoff_date('event_date') %}

-- port_name is the World Port Index port (int_position_ports), as in int_position_steps.
select
    s.mmsi,
    s.partition_date as event_date,
    array_agg(
        struct(s.event_timestamp, s.latitude, s.longitude, s.speed_over_ground, s.course_over_ground, s.heading, pp.port_name)
        order by s.event_timestamp desc limit 1
    )[offset(0)] as last_ping
from {{ ref('stg_vessel_positions') }} s
left join (
    select mmsi, event_timestamp, port_name
    from {{ ref('int_position_ports') }}
    {% if is_incremental() %}
    where event_date >= {{ first_date }}
    {% endif %}
) pp using (mmsi, event_timestamp)
{% if is_incremental() %}
where s.partition_date >= {{ first_date }}
{% endif %}
group by s.mmsi, s.partition_date
