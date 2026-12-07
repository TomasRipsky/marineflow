{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'metric_date', 'data_type': 'date'}
) }}

{% set first_date = incremental_cutoff_date('metric_date') %}

with silver as (
    select
        s.partition_date,
        s.mmsi,
        s.event_timestamp,
        s.dq_flags,
        coalesce(m.vessel_type_normalized, 'unknown') = 'unknown'          as is_unknown_type
    from {{ source('silver', 'vessel_positions_clean') }} s
    left join {{ ref('stg_vessel_metadata') }} m using (mmsi)
    where s.partition_date >= {{ first_date }}
),

silver_daily as (
    select
        partition_date                                                          as metric_date,
        count(*)                                                                as silver_rows,
        count(*) - count(distinct concat(mmsi, '|', cast(event_timestamp as string))) as duplicates_removed,
        count(distinct mmsi)                                                    as vessels,
        {{ dq_flag_pct('null_island') }}                                           as pct_null_island,
        {{ dq_flag_pct('invalid_mmsi') }}                                          as pct_invalid_mmsi,
        {{ dq_flag_pct('implausible_sog') }}                                       as pct_implausible_sog,
        {{ dq_flag_pct('unknown_flag') }}                                          as pct_unknown_flag,
        round(100 * safe_divide(count(distinct if(is_unknown_type, mmsi, null)), count(distinct mmsi)), 3)
                                                                                as pct_unknown_type
    from silver
    group by partition_date
),

-- Latency is message time -> Bronze ingestion, which the stream stamps on arrival. Silver's
-- processing_timestamp is not used: a Silver backfill stamps the backfill time (2026-10-02 showed ~58 days).
-- Rows ingested more than latency_max_lag_hours after their message time were not streamed (replays, reloads)
-- and are left out; a day with no streamed rows has null latency.
bronze_daily as (
    select
        partition_date                                                          as metric_date,
        approx_quantiles(streamed_lag_seconds, 100)[safe_offset(50)]            as latency_p50_seconds,
        approx_quantiles(streamed_lag_seconds, 100)[safe_offset(99)]            as latency_p99_seconds,
        count(*)                                                                as bronze_rows
    from (
        select
            partition_date,
            if(timestamp_diff(ingestion_timestamp, time_utc, second) <= {{ var('latency_max_lag_hours') }} * 3600,
               timestamp_diff(ingestion_timestamp, time_utc, second), null) as streamed_lag_seconds
        from {{ source('bronze', 'vessel_positions_raw') }}
        where partition_date >= {{ first_date }}
    )
    group by partition_date
),

rejected_positions as (
    select partition_date as metric_date, count(*) as rejected_positions
    from {{ source('bronze', 'vessel_positions_rejected') }}
    where partition_date >= {{ first_date }}
    group by partition_date
),

rejected_metadata as (
    select partition_date as metric_date, count(*) as rejected_metadata
    from {{ source('bronze', 'vessel_metadata_rejected') }}
    where partition_date >= {{ first_date }}
    group by partition_date
)

select
    s.*,
    b.latency_p50_seconds,
    b.latency_p99_seconds,
    coalesce(b.bronze_rows, 0)                                              as bronze_rows,
    round(100 * safe_divide(abs(coalesce(b.bronze_rows, 0) - s.silver_rows), b.bronze_rows), 3)
                                                                            as bronze_silver_diff_pct,
    coalesce(rp.rejected_positions, 0)                                      as rejected_positions,
    coalesce(rm.rejected_metadata, 0)                                       as rejected_metadata,
    current_timestamp()                                                     as computed_at
from silver_daily s
left join bronze_daily b        using (metric_date)
left join rejected_positions rp using (metric_date)
left join rejected_metadata rm  using (metric_date)
