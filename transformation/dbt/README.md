# MarineFlow dbt project

Turns the Silver external tables (BigQuery over GCS Parquet) into the analytics in `marineflow_gold`. The Airflow DAG
`marineflow_pipeline` runs it every hour; unit tests run in CI.

## Which model answers which question

| Model | Question | Grain |
|---|---|---|
| `vessel_activity_summary` | How far did a vessel travel today, how fast, how long in port, how many gaps? | mmsi, date_day |
| `port_traffic` | How many vessels, of which types, used each port zone today? | port_name, date_day |
| `vessel_dark_events` | When did a vessel go silent for at least `ais_gap_minutes`, and where did it reappear? | one AIS gap |
| `vessel_speed_anomalies` | Which steps between pings were position jumps, too fast for the vessel type, or sudden speed changes? | one step |
| `vessel_loitering` | Which vessels idled in one 0.1 degree cell outside port zones, and for how long? | one session |
| `vessel_erratic_course` | Which vessels made many sharp turns while moving? | mmsi, date_day |
| `vessel_risk_score` | Which vessels combine the most signals over the last 30 days (0-100)? | mmsi, score_date |
| `dq_daily_metrics` | Is the data healthy: duplicates, dq flags, unknown flags/types, latency, Bronze vs Silver, rejects? | metric_date |

Each model's description in its `schema.yml` states the rule exactly.

## Layers

```
models/staging/       views in marineflow_silver: stg_vessel_metadata (latest per MMSI), stg_vessel_positions (deduplicated, unusable dq flags dropped)
models/intermediate/  tables in marineflow_intermediate: int_vessel_last_ping_daily, int_position_steps (each ping with the previous one)
models/marts/         tables in marineflow_gold, contracts enforced
tests/                singular data tests (Bronze-Silver reconciliation, hourly volume, loitering overlaps)
```

Rules:

- **Only staging reads Silver**, and every read filters on `partition_date` (external tables prune on nothing else).
  Read `stg_vessel_positions` with a `partition_date` filter.
- **Per-vessel ordering lives in `int_position_steps`.** A detector that needs the previous ping, the distance or the
  seconds between pings reads it from there; do not write another `lag()` over positions.
- **Thresholds are vars** in `dbt_project.yml`. The C3 names are shared with the hot path (Python) and a test keeps
  them equal: change both sides together.
- **Incremental cutoffs use `incremental_cutoff_date()`**: it resolves to a date literal (so BigQuery prunes) and falls
  back to 1970-01-01 on an empty table.
- Marts with an enforced contract use `on_schema_change: append_new_columns`; removing a column needs a
  `--full-refresh` of that mart (it writes to the real gold dataset: ask first).
- Data test failures are stored in `marineflow_dq`.

## Adding things

- **A detector:** a mart that reads `int_position_steps`, a surrogate key, its columns with `data_type` in
  `models/marts/schema.yml`, a unit test per edge case in `models/marts/unit_tests.yml`, and a task in the DAG.
- **A Silver column:** add it to `models/staging/sources.yml` and `stg_vessel_positions` (and the Terraform schema,
  owned elsewhere).
- **A data-quality check:** a column test on `dq_daily_metrics`, or a singular test in `tests/` that filters on
  `partition_date`.

## Commands

```bash
../../venv/bin/dbt parse --profiles-dir .
../../venv/bin/dbt compile --profiles-dir .
../../venv/bin/dbt test --select test_type:unit --profiles-dir .   # creates small temp tables (12 h expiry)
```

`dbt run`, `dbt build`, `dbt test` on data tests and `--full-refresh` write to or scan the real project: ask first.
