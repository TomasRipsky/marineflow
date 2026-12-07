# MarineFlow dbt project

Turns the Silver BigLake tables (BigQuery reading the Delta tables on GCS through the connection `marineflow-lake`)
into the analytics in `marineflow_gold`. The Airflow DAG `marineflow_pipeline` runs it every hour with `--target prod`;
CI only parses it (no credentials).

## Which model answers which question

| Model | Question | Grain |
|---|---|---|
| `vessel_activity_summary` | How far did a vessel travel today, how fast, how long in port, how many gaps? | mmsi, date_day |
| `port_traffic` | How many vessels, of which types, used each World Port Index port today? | port_id, date_day |
| `vessel_dark_events` | When did a vessel go silent for at least `ais_gap_minutes`, and where did it reappear? | one AIS gap |
| `vessel_speed_anomalies` | Which steps between pings were position jumps, too fast for the vessel type, or sudden speed changes? (`episode_id` groups consecutive steps of one anomaly) | one step |
| `vessel_loitering` | Which vessels idled in one 0.1 degree cell outside ports, and for how long? | one session |
| `vessel_erratic_course` | Which vessels made many sharp turns while moving? | mmsi, date_day |
| `vessel_risk_score` | Which vessels combine the most signals over the last 30 days (0-100)? | mmsi, score_date |
| `dq_daily_metrics` | Is the data healthy: duplicates, dq flags, unknown flags/types, latency, Bronze vs Silver, rejects? | metric_date |

Each model's description in its `schema.yml` states the rule exactly.

## Layers

```
models/staging/       views in marineflow_silver: stg_vessel_metadata (latest per MMSI), stg_vessel_positions (deduplicated, unusable dq flags dropped)
models/intermediate/  incremental tables in marineflow_intermediate:
                        int_ingestion_hours         positions per hour and is_covered (the pipeline was ingesting)
                        int_position_ports          the nearest World Port Index port within port_radius_km of a position
                        int_vessel_last_ping_daily  each vessel's last ping per day (carries the previous ping across runs)
                        int_position_steps          each ping with the previous one, gap_observed, seconds and distance
models/marts/         tables in marineflow_gold, contracts enforced
seeds/                world_port_index (the port catalogue), loaded into marineflow_intermediate
tests/                singular data tests (Bronze-Silver reconciliation, hourly volume, loitering overlaps)
```

## Ports: the World Port Index seed

Every port column of the intermediate and gold layers (`port_id`, `port_name`, `port_country`, `is_in_port_zone`,
"outside ports" in loitering and erratic course, port traffic, port-to-port dark events) comes from
`seeds/world_port_index.csv`, not from Silver's 15 port boxes (Silver still writes them; nothing in gold reads them).

- **Source:** the World Port Index (Pub. 150) of the US National Geospatial-Intelligence Agency (NGA),
  https://msi.nga.mil/Publications/WPI. The file was exported from BigQuery's public copy of it,
  `bigquery-public-data.geo_international_ports.world_port_index` (3,669 ports, the 2019 edition; msi.nga.mil was
  under maintenance on 2026-12-07). Columns kept: `index_number` as `port_id`, `port_name` (title case), `country`
  (ISO alpha-2) as `port_country`, `port_latitude`, `port_longitude` (6 decimals), `harbor_size`.
- **Licence:** a work of the US government, in the public domain (no copyright in the United States).
- **Refresh:** download `UpdatedPub150.csv` from msi.nga.mil (or rerun the export), keep the same six columns and
  names, then `dbt seed` and a `--full-refresh` of `int_position_ports` and its dependants.
- **Matching:** `int_position_ports` gives a position the nearest port within `port_radius_km` (5 km). Ports and
  positions meet in a 0.1 degree grid (a port is copied into every cell its radius touches, wrapping at the
  antimeridian) before `st_distance`, so there is no cross join. The radius was chosen on 2026-10-02: 5 km catches
  62% of moored stationary vessels and 4% of cargo/tankers underway above 12 kn; 10 km would catch 76% and 12%.
- The Airflow DAG runs `dbt seed --select world_port_index` before the intermediate models (a load job, no query
  cost).

Rules:

- **Only staging reads Silver**, and every read filters on `partition_date` (external tables prune on nothing else).
  Read `stg_vessel_positions` with a `partition_date` filter.
- **Per-vessel ordering lives in `int_position_steps`.** A detector that needs the previous ping, the distance or the
  seconds between pings reads it from there; do not write another `lag()` over positions.
- **Thresholds are vars** in `dbt_project.yml`. The C3 names are shared with the hot path
  (`processing/marineflow/reference/detection.py`, `SHARED_WITH_DBT`) and a test keeps them equal: change both
  sides together.
- **Incremental cutoffs use `incremental_cutoff_date()`**: it resolves to a date literal (so BigQuery prunes) and falls
  back to 1970-01-01 on an empty table.
- Marts with an enforced contract use `on_schema_change: append_new_columns`; removing a column needs a
  `--full-refresh` of that mart (it writes to the real gold dataset: ask first).
- Data test failures are stored in `marineflow_dq`.

## Datasets per target

`generate_schema_name` writes the configured dataset names on `prod` only. Every other target prefixes them:
`--target dev` builds `dev_marineflow_silver` (staging views), `dev_marineflow_intermediate`, `dev_marineflow_gold`
and `dev_marineflow_dq`, so a local run never overwrites what the DAG produces. Sources (`sources.yml`) read the real
`marineflow_bronze` / `marineflow_silver` on `dev` and `prod`, and the `test_` prefixed datasets on `--target test`
(those test datasets were deleted on 2026-11-29; recreate them before using that target). Only Airflow runs `prod`.

## Incremental runs

- **A `--full-refresh` does not exercise the incremental branch.** A `ref` used only inside `{% if is_incremental() %}`
  is invisible to dbt's dependency graph unless the model carries a `-- depends_on: {{ ref('...') }}` hint
  (`int_position_steps` has one for `int_vessel_last_ping_daily`): full refreshes passed while every incremental run
  failed to compile. After changing a model, build it twice on `dev`: once full, once incremental.
- **AIS gaps need coverage.** `int_ingestion_hours.is_covered` is true for hours with at least
  `coverage_min_positions_per_hour` positions. `int_position_steps.gap_observed` is false when a silence spans an
  uncovered hour (our own outage, not the vessel's), and a previous ping older than `prev_ping_lookback_days` is
  ignored. Without this, a pause of the pipeline gave every vessel a gap (21,718 false gaps in two days).
- Staging nulls the SOG of rows flagged `implausible_sog` (stuck transponders at ~102.2 kn) so no model averages it.

## Adding things

- **A detector:** a mart that reads `int_position_steps`, a surrogate key, its columns with `data_type` in
  `models/marts/schema.yml`, a unit test per edge case in `models/marts/unit_tests.yml`, and a task in the DAG.
- **A Silver column:** add it in `processing/marineflow/transforms/silver/`, then to `models/staging/sources.yml` and
  `stg_vessel_positions`. BigQuery reads the schema from the Delta log, so Terraform needs no change;
  `tests/test_schema_alignment.py` checks that dbt only reads columns the package writes.
- **A data-quality check:** a column test on `dq_daily_metrics`, or a singular test in `tests/` that filters on
  `partition_date`.

## Commands

```bash
../../venv/bin/dbt parse --profiles-dir .
../../venv/bin/dbt compile --profiles-dir . --target dev
../../venv/bin/dbt build --select <model>+ --profiles-dir . --target dev       # writes dev_* datasets only
../../venv/bin/dbt test --select test_type:unit --profiles-dir . --target dev  # temp tables in dev_* (12 h expiry)
```

Unit tests create small temp tables in the target's datasets, so run them on `dev` or `test`, never `prod`.
`dev` still scans the real Silver tables (cost). Anything with `--target prod`, and any `--full-refresh` on it,
writes the real datasets: ask the owner first.
