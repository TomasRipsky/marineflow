{{ config(
    materialized='incremental',
    unique_key='score_id',
    incremental_strategy='merge',
    partition_by={'field': 'score_date', 'data_type': 'date'},
    cluster_by=['flag_country']
) }}

{% set w = var('risk_weights') %}
{% set window_days = var('risk_window_days') %}
{% set first_score_date = incremental_cutoff_date('score_date') if is_incremental() else "date '1970-01-01'" %}
{% set first_event_date = "date_sub(" ~ first_score_date ~ ", interval " ~ (window_days - 1) ~ " day)" %}

with score_days as (
    select
        mmsi,
        date_day        as score_date,
        vessel_name,
        vessel_type     as vessel_type_normalized,
        flag_country,
        last_known_port
    from {{ ref('vessel_activity_summary') }}
    where date_day >= {{ first_score_date }}
),

daily_signals as (
    select
        mmsi,
        event_date,
        count(*)                                       as dark_events,
        countif(reappeared_in_other_port)              as port_change_gaps,
        0                                              as speed_anomalies,
        0                                              as speed_mismatches,
        0                                              as loiter_events,
        sum(case severity
                when 'CRITICAL' then {{ w.ais_gap_critical }}
                when 'HIGH'     then {{ w.ais_gap_high }}
                else                 {{ w.ais_gap_medium }}
            end)
        + countif(reappeared_in_other_port) * {{ w.port_change_gap }} as points
    from {{ ref('vessel_dark_events') }}
    where event_date >= {{ first_event_date }}
    group by mmsi, event_date

    union all

    -- Speed anomalies score per episode (a fast run of 20 minutes is one event, not one per step), on the day it began.
    select
        mmsi,
        event_date,
        0, 0,
        count(*),
        countif(anomaly_type = 'SPEED_MISMATCH'),
        0,
        sum(case anomaly_type
                when 'SPEED_MISMATCH'      then {{ w.speed_mismatch }}
                when 'OVER_TYPE_LIMIT'     then {{ w.over_type_limit }}
                when 'SUDDEN_SPEED_CHANGE' then {{ w.sudden_speed_change }}
            end)
    from (
        select mmsi, episode_id, any_value(anomaly_type) as anomaly_type, min(event_date) as event_date
        from {{ ref('vessel_speed_anomalies') }}
        where event_date >= {{ first_event_date }}
          and anomaly_type in ('SPEED_MISMATCH', 'OVER_TYPE_LIMIT', 'SUDDEN_SPEED_CHANGE')
        group by mmsi, episode_id
    )
    group by mmsi, event_date

    union all

    select mmsi, event_date, 0, 0, 0, 0, count(*), count(*) * {{ w.loitering }}
    from {{ ref('vessel_loitering') }}
    where event_date >= {{ first_event_date }}
    group by mmsi, event_date
),

scored as (
    select
        d.mmsi,
        d.score_date,
        any_value(d.vessel_name)            as vessel_name,
        any_value(d.vessel_type_normalized) as vessel_type_normalized,
        any_value(d.flag_country)           as flag_country,
        any_value(d.last_known_port)        as last_known_port,
        sum(s.dark_events)                  as dark_events_30d,
        sum(s.port_change_gaps)             as port_change_gaps_30d,
        sum(s.speed_anomalies)              as speed_anomalies_30d,
        sum(s.speed_mismatches)             as speed_mismatches_30d,
        sum(s.loiter_events)                as loiter_events_30d,
        sum(s.points)                       as risk_points
    from score_days d
    join daily_signals s
      on s.mmsi = d.mmsi
     and s.event_date between date_sub(d.score_date, interval {{ window_days - 1 }} day) and d.score_date
    group by d.mmsi, d.score_date
)

select
    to_hex(md5(concat(mmsi, cast(score_date as string)))) as score_id,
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
    least(risk_points, 100) as risk_score,
    score_date
from scored
where risk_points > 0
