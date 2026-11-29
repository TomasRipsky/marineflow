{{ config(
    materialized='incremental',
    unique_key='score_id',
    incremental_strategy='merge',
    partition_by={'field': 'score_date', 'data_type': 'date'},
    cluster_by=['flag_country']
) }}

{% set w = var('risk_weights') %}
{% set window_start = "date_sub(current_date(), interval " ~ var('risk_window_days') ~ " day)" %}

with dark as (
    select
        mmsi,
        count(*)                                   as dark_events,
        countif(severity = 'CRITICAL')             as critical_gaps,
        countif(severity = 'HIGH')                 as high_gaps,
        countif(severity = 'MEDIUM')               as medium_gaps,
        countif(reappeared_in_other_port)          as port_change_gaps
    from {{ ref('vessel_dark_events') }}
    where event_date >= {{ window_start }}
    group by mmsi
),

speed as (
    select
        mmsi,
        count(*)                                   as speed_anomalies,
        countif(anomaly_type = 'SPEED_MISMATCH')   as speed_mismatches,
        countif(anomaly_type = 'OVER_TYPE_LIMIT')  as over_type_limit,
        countif(anomaly_type = 'SUDDEN_SPEED_CHANGE') as sudden_speed_changes
    from {{ ref('vessel_speed_anomalies') }}
    where event_date >= {{ window_start }}
      and anomaly_type != 'POSITION_JUMP'
    group by mmsi
),

loiter as (
    select mmsi, count(*) as loiter_events
    from {{ ref('vessel_loitering') }}
    where event_date >= {{ window_start }}
    group by mmsi
),

vessels as (
    select
        mmsi,
        {{ latest_non_null('vessel_name', 'last_seen') }}  as vessel_name,
        {{ latest_non_null('vessel_type', 'last_seen') }}  as vessel_type_normalized,
        {{ latest_non_null('flag_country', 'last_seen') }} as flag_country,
        {{ latest_non_null('last_known_port', 'last_seen') }} as last_known_port
    from {{ ref('vessel_activity_summary') }}
    where date_day >= {{ window_start }}
    group by mmsi
),

signals as (
    select
        v.*,
        coalesce(d.dark_events, 0)          as dark_events_30d,
        coalesce(d.port_change_gaps, 0)     as port_change_gaps_30d,
        coalesce(s.speed_anomalies, 0)      as speed_anomalies_30d,
        coalesce(s.speed_mismatches, 0)     as speed_mismatches_30d,
        coalesce(l.loiter_events, 0)        as loiter_events_30d,
        coalesce(d.critical_gaps, 0)        * {{ w.ais_gap_critical }}
        + coalesce(d.high_gaps, 0)          * {{ w.ais_gap_high }}
        + coalesce(d.medium_gaps, 0)        * {{ w.ais_gap_medium }}
        + coalesce(d.port_change_gaps, 0)   * {{ w.port_change_gap }}
        + coalesce(s.speed_mismatches, 0)   * {{ w.speed_mismatch }}
        + coalesce(s.over_type_limit, 0)    * {{ w.over_type_limit }}
        + coalesce(s.sudden_speed_changes, 0) * {{ w.sudden_speed_change }}
        + coalesce(l.loiter_events, 0)      * {{ w.loitering }}   as risk_points
    from vessels v
    left join dark   d using (mmsi)
    left join speed  s using (mmsi)
    left join loiter l using (mmsi)
)

select
    to_hex(md5(concat(mmsi, cast(current_date() as string)))) as score_id,
    mmsi,
    vessel_name,
    vessel_type_normalized,
    flag_country,
    last_known_port,
    dark_events_30d,
    port_change_gaps_30d,
    speed_anomalies_30d,
    speed_mismatches_30d,
    loiter_events_30d,
    risk_points,
    least(risk_points, 100)                                   as risk_score,
    current_date()                                            as score_date
from signals
where risk_points > 0
