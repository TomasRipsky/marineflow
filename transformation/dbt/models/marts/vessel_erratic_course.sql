{{ config(
    partition_by={'field': 'date_day', 'data_type': 'date'},
    cluster_by=['mmsi']
) }}

select
    {{ dbt_utils.generate_surrogate_key(['mmsi', 'date_day']) }} as alert_id,
    mmsi,
    date_day,
    vessel_name,
    flag_country,
    vessel_type,
    primary_ocean_region                    as ocean_region,
    last_known_port,
    case
        when sharp_turns > 20 then 'high'
        when sharp_turns > 10 then 'medium'
        else 'low'
    end                                     as severity,
    sharp_turns,
    avg_heading_change,
    concat(
        cast(sharp_turns as string),
        ' sharp turns (>{{ var("sharp_turn_degrees") }} degrees), average heading change ',
        cast(round(avg_heading_change, 1) as string),
        ' degrees'
    )                                       as description,
    avg_speed_knots,
    last_latitude                           as latitude,
    last_longitude                          as longitude,
    last_seen                               as last_position_timestamp,
    current_timestamp()                     as gold_processed_at
from {{ ref('vessel_activity_summary') }}
where sharp_turns > 10
  and avg_speed_knots > 1   -- vessels swinging at anchor turn without going anywhere
