{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'date_day', 'data_type': 'date'},
    cluster_by=['port_name', 'port_country']
) }}

with positions as (
    select
        *,
        prev_port_name is null or prev_port_name != port_name as is_port_entry
    from {{ ref('int_position_steps') }}
    where port_id is not null
    {% if is_incremental() %}
      and event_date >= {{ incremental_cutoff_date('date_day') }}
    {% endif %}
)

select
    port_id,
    port_name,
    port_country,
    harbor_size,
    event_date                                  as date_day,

    count(distinct mmsi)                        as unique_vessels,
    count(*)                                    as total_position_reports,

    -- Distinct vessels per Silver category. A vessel has a single type (latest metadata), so these columns sum to
    -- unique_vessels. other_vessels is the catch-all (other, unknown, wing_in_ground). Keep the categories in sync
    -- with the Silver metadata job.
    count(distinct if(vessel_type_normalized = 'cargo',               mmsi, null)) as cargo_vessels,
    count(distinct if(vessel_type_normalized = 'tanker',              mmsi, null)) as tanker_vessels,
    count(distinct if(vessel_type_normalized = 'passenger',           mmsi, null)) as passenger_vessels,
    count(distinct if(vessel_type_normalized = 'fishing',             mmsi, null)) as fishing_vessels,
    count(distinct if(vessel_type_normalized = 'tug',                 mmsi, null)) as tug_vessels,
    count(distinct if(vessel_type_normalized = 'special_craft',       mmsi, null)) as special_craft_vessels,
    count(distinct if(vessel_type_normalized = 'sailing_or_pleasure', mmsi, null)) as sailing_or_pleasure_vessels,
    count(distinct if(vessel_type_normalized = 'high_speed_craft',    mmsi, null)) as high_speed_craft_vessels,
    count(distinct if(
        coalesce(vessel_type_normalized, 'unknown') not in (
            'cargo', 'tanker', 'passenger', 'fishing', 'tug',
            'special_craft', 'sailing_or_pleasure', 'high_speed_craft'
        ), mmsi, null))                                                            as other_vessels,

    count(distinct flag_country)                as distinct_flag_countries,

    round(avg(speed_over_ground), 2)            as avg_speed_in_port,
    round(max(speed_over_ground), 2)            as max_speed_in_port,

    countif(seconds_since_prev >= {{ var('min_ping_interval_seconds') }}
        and speed_change_knots >= {{ var('sudden_speed_change_knots') }}) as sudden_speed_changes,
    round(avg(speed_change_knots), 3)           as avg_speed_change_knots,

    count(distinct if(is_port_entry, mmsi, null)) as vessel_entries,

    min(event_timestamp)                        as first_activity,
    max(event_timestamp)                        as last_activity,

    current_timestamp()                         as gold_processed_at
from positions
group by port_id, port_name, port_country, harbor_size, event_date
