# MarineFlow

**A real-time monitoring layer for ships, with an analytics layer on top.** MarineFlow ingests the live AIS feed (the position, speed and identity every vessel broadcasts), raises alerts within seconds, keeps a Delta Lake of every position, and turns it into hourly, tested analytics: vessel activity, port traffic, behaviour detectors, a daily risk score and data-quality metrics.

[![CI](https://github.com/TomasRipsky/marineflow/actions/workflows/ci.yml/badge.svg)](https://github.com/TomasRipsky/marineflow/actions/workflows/ci.yml)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.7-231F20?logo=apachekafka&logoColor=white)
![Spark](https://img.shields.io/badge/Spark-3.5%20Structured%20Streaming-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2-00ADD4)
![dbt](https://img.shields.io/badge/dbt-BigQuery%201.12-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.8-017CEE?logo=apacheairflow&logoColor=white)
![Terraform](https://img.shields.io/badge/Terraform-%E2%89%A51.6-7B42BC?logo=terraform&logoColor=white)

> A personal data-engineering project that runs a realistic streaming stack end to end. Kafka, Spark, Airflow, Prometheus and Grafana run locally in Docker; the lake (GCS) and the warehouse (BigQuery) are real GCP services, provisioned with Terraform.

![MarineFlow architecture](docs/img/architecture.svg)

**Project site:** <https://tomasripsky.github.io/marineflow/> (real numbers read from BigQuery; source in [`site/`](site/)).

## At a glance

| | |
|---|---|
| **Streaming** | 1 Python package (`processing/marineflow`), 5 streams (Bronze x2, Silver x2, hot alerts), one container each, plus `lake-maintenance`; 6 Kafka topics |
| **Lake** | Bronze, Silver and two reject tables in Delta Lake on GCS; exactly-once appends; hourly OPTIMIZE, daily VACUUM; read by BigQuery as BigLake tables |
| **Batch** | dbt: staging, intermediate and 8 gold models (in `models/marts`), **76 data tests**, unit tests, enforced contracts |
| **Orchestration** | 1 Airflow DAG, hourly, 11 tasks |
| **Quality** | **280 unit tests** (real Spark included), 1 Spark smoke test, GitHub Actions CI on every push |
| **Infrastructure** | Terraform (IAM, GCS, BigQuery and its lake connection), 15 Docker Compose services |
| **Reference data** | 291 MID codes → 228 flag states (the full ITU table) · 79 AIS ship-type codes → 11 categories · 13 navigation statuses · 15 port zones (Silver) · 3,669 World Port Index ports (gold) · 11 ocean boxes → 7 regions |

## Contents

- [How it works](#how-it-works)
- [Layers](#layers)
- [Data quality](#data-quality)
- [Running it](#running-it)
- [Observability](#observability)
- [Tests and CI](#tests-and-ci)
- [Known limits](#known-limits)
- [What was found and fixed](#what-was-found-and-fixed)
- [Project structure](#project-structure)

| You want to... | Read |
|---|---|
| change a stream, a transform or a reference table | [processing/marineflow/README.md](processing/marineflow/README.md) |
| change a dbt model, a threshold or a data test | [transformation/dbt/README.md](transformation/dbt/README.md) |
| start, stop and watch the streams | [scripts/README.md](scripts/README.md) |
| wipe everything and run it again, with a check per layer | [FRESH_START.md](FRESH_START.md) |
| know how the repository is worked on | [CONTRIBUTING.md](CONTRIBUTING.md) |

---

## How it works

AIS is public, global and constant. MarineFlow reads it twice, on purpose:

| | Hot path | Cold path |
|---|---|---|
| **Purpose** | Flag what looks wrong the moment it happens: a speed no ship reaches, a vessel gone silent | Understand behaviour over time: gaps, anomalies, loitering, port traffic, risk |
| **Latency** | Seconds (30-second micro-batches) | Hourly |
| **Engine** | Spark, per-vessel state (`applyInPandasWithState`) | Spark → Delta on GCS → BigQuery (BigLake) → dbt |
| **Output** | Kafka topic `vessel-alerts` | Gold tables in BigQuery |

Both read the same Bronze topic; neither knows the other exists.

1. **AIS producer** (Python, on the host) reads aisstream.io over a WebSocket and publishes the raw JSON to Kafka, keyed by MMSI so each vessel's messages keep their order. What fails to publish goes to `dead-letter-queue`.
2. **Bronze streams** read each raw topic, write the accepted rows to a Delta table and to a `*-bronze` topic, and keep refused rows in a `_rejected` table with the reason.
3. **Silver streams** read the Bronze topics, type, clean and enrich (flag state, ocean region, port zone, movement deltas, `dq_flags`) and append to Delta.
4. **Hot alerts** reads `vessel-positions-bronze` and writes alerts to `vessel-alerts`.
5. **BigQuery** reads the Delta tables in place as BigLake tables, through a Cloud resource connection: no load step, no copy.
6. **dbt**, run hourly by **Airflow**, builds staging views, intermediate tables and the gold marts, then runs the data tests.

| Topic | Written by | Read by |
|---|---|---|
| `vessel-positions` | producer | `bronze_positions` |
| `vessel-metadata` | producer | `bronze_metadata` |
| `vessel-positions-bronze` | `bronze_positions` | `silver_positions`, `hot_alerts` |
| `vessel-metadata-bronze` | `bronze_metadata` | `silver_metadata` |
| `vessel-alerts` | `hot_alerts` | Grafana, any consumer |
| `dead-letter-queue` | producer | (inspection) |

6 Kafka topics, created by the `kafka-init-topics` service (auto-create is off); 3 partitions each, 1 for the dead-letter queue.

---

## Layers

![Medallion layers](docs/img/medallion.svg)

### Streams: one package, one process per stream

`processing/marineflow` replaced five standalone scripts. It has one copy of every shared piece (configuration, reference data, I/O, transforms) and one entry point, `run.py`, that starts a stream by name or runs a batch command. The 5 streams are `bronze_positions`, `bronze_metadata`, `silver_positions`, `silver_metadata` and `hot_alerts`; each runs in its own Compose service with `restart: unless-stopped` and `init: true`, so a JVM that dies ends its container and Docker restarts that stream alone, from its checkpoint. A stream stops cleanly between micro-batches when its stop marker appears (`scripts/streams.sh stop`).

Where a change goes (a new column, an alert rule, a port) is in the [package README](processing/marineflow/README.md).

### Bronze and Silver: Delta Lake on GCS

| Table (BigQuery) | Delta path | What it holds |
|---|---|---|
| `marineflow_bronze.vessel_positions_raw` | `bronze/vessel_positions` | Position reports as received (PascalCase: Class A `PositionReport`, Class B `StandardClassBPositionReport` / `ExtendedClassBPositionReport`), `MessageType`, lineage columns; partitioned by date and hour |
| `marineflow_bronze.vessel_metadata_raw` | `bronze/vessel_metadata` | Static data as received: Class A `ShipStaticData` and Class B `StaticDataReport` (part A: name; part B: type, call sign), with `MessageType`, `PartNumber` and the AIS message time `time_utc` |
| `marineflow_bronze.vessel_positions_rejected`, `vessel_metadata_rejected` | `bronze/*_rejected` | Rows Bronze refused, with `_reject_reason` (missing MMSI or position, position not available or out of range, unreadable time) |
| `marineflow_silver.vessel_positions_clean` | `silver/vessel_positions` | snake_case, AIS "not available" values as null, flag from the MMSI's MID, ocean region, port zone, `speed_change_knots`, `heading_change_degrees` (smallest angle), `seconds_since_prev_ping`, `dq_flags` |
| `marineflow_silver.vessel_metadata` | `silver/vessel_metadata` | Static data: type category, IMO with check digit, dimensions, draught (0 → null), AIS message time `event_timestamp`, `message_type` |

- **Exactly-once writes.** Every `foreachBatch` append carries `txnAppId` (stream name plus a hash of its checkpoint) and `txnVersion` (the batch id). Delta skips a version it has already committed, so a batch replayed after a crash adds nothing. The Bronze → Kafka write stays at-least-once; dbt staging deduplicates what reaches it.
- **Maintenance.** `lake-maintenance` runs `run.py maintain`: OPTIMIZE of the two newest partitions of every table each hour, VACUUM (168 h retention) once a day.
- **Batch commands.** `run.py init` makes every lake table Delta (converts Parquet in place, creates missing tables empty so BigQuery can create its BigLake table); `run.py backfill silver_positions|silver_metadata [--date D]` rebuilds Silver from Bronze, replacing only the partitions it rebuilds, in one commit.

### Hot path

Each vessel keeps one reference ping in its state. A new ping is compared with it only when they are at least 30 s and 100 m apart (closer is GPS jitter), and a calculated speed above 60 kn is a position jump, treated as bad data. Alerts, named like their gold counterparts:

| Alert | Rule |
|---|---|
| `SPEED_MISMATCH` | Calculated speed above 35 kn and the reported SOG disagrees by at least 10 kn |
| `OVER_SPEED_LIMIT` | Calculated speed above 35 kn, consistent with the reported SOG |
| `SUDDEN_SPEED_CHANGE` | Reported SOG changed by 10 kn or more, the track confirms it (an unconfirmed jump is a transponder error), and the next measured interval holds the new speed |
| `AIS_GAP` | No ping for 120 minutes, raised by the state timeout without waiting for the vessel to reappear |

A vessel raises each speed alert type at most once per 60 minutes (ping time). Before the hold and the cooldown, a 15-minute live run raised 148 `SUDDEN_SPEED_CHANGE` against 5 other alerts: over 30 s intervals, 100-200 m of GPS noise moves the calculated speed by 6-13 kn and "confirmed" SOG glitches.

The thresholds shared with dbt live in `processing/marineflow/reference/detection.py` and in the dbt vars; a test keeps them equal.

### dbt: staging, intermediate, marts

```
staging        stg_vessel_positions (deduplicated per mmsi + event_timestamp, unusable dq flags dropped), stg_vessel_metadata (latest per MMSI by message time; Class B parts A and B combined)
intermediate   int_position_steps (each ping with its true previous ping, across batches and days), int_vessel_last_ping_daily,
               int_ingestion_hours (the hours the pipeline was actually ingesting)
marts (gold)   8 gold models, contracts enforced
```

| Model | Question |
|---|---|
| `vessel_activity_summary` | How far did a vessel travel today, how fast, how long in port, how many gaps? |
| `port_traffic` | How many vessels, of which types, used each port today? Ports are the 3,669 of the NGA World Port Index, a position belongs to the nearest one within 5 km |
| `vessel_dark_events` | When did a vessel go silent for at least 2 hours, and where did it reappear? Only silences the pipeline fully observed |
| `vessel_speed_anomalies` | Steps between pings classed as `POSITION_JUMP`, `SOG_GLITCH` (data errors), `SPEED_MISMATCH`, `OVER_TYPE_LIMIT`, `SUDDEN_SPEED_CHANGE` |
| `vessel_loitering` | Sessions (gaps and islands) of slow movement in one 0.1° cell outside ports, at least 3 hours |
| `vessel_erratic_course` | Vessel-days with many COG changes over 45° on measurable steps, underway, outside ports |
| `vessel_risk_score` | Per vessel and data day, the weighted signals of the trailing 30 days, 0-100 |
| `dq_daily_metrics` | Duplicates removed, share of each dq flag, unknown flags and types, ingestion latency (streamed Bronze rows only), Bronze vs Silver, rejects |

Datasets follow the dbt target: `prod` writes to the real datasets (`marineflow_silver` views, `marineflow_intermediate`, `marineflow_gold`, failures in `marineflow_dq`); `dev` and `test` write to `dev_*` / `test_*` copies, so a local run never overwrites production. Rules, thresholds and where to add a detector are in the [dbt README](transformation/dbt/README.md); each model's exact rule is in its `schema.yml`.

### The DAG

`marineflow_pipeline`, hourly at :05, 11 tasks: `check_silver_data_arrived` → `dbt_source_freshness` (side branch) and `dbt_staging` → `dbt_intermediate` → batch models, dark events, speed anomalies and loitering in parallel → erratic course (after the batch models) and risk score (after the detectors) → `dbt_test`.

---

## Data quality

| Control | Where |
|---|---|
| Bronze keeps refused rows apart, with a reason | `*_rejected` Delta tables |
| Silver flags instead of dropping: `null_island`, `invalid_mmsi`, `implausible_sog`, `unknown_flag` | `dq_flags` column |
| Replayed rows removed; unusable rows (null island, invalid MMSI) dropped; SOG flagged implausible nulled | `stg_vessel_positions` |
| Source freshness of Silver | `dbt_source_freshness` task |
| Bronze vs Silver hourly reconciliation, hourly volume anomaly, loitering sessions never overlap | singular tests in `transformation/dbt/tests/` |
| Coverage: a silence spanning our own outage is not a vessel's AIS gap | `int_ingestion_hours`, `int_position_steps.gap_observed` |
| Contracts (names and types) on every mart; unit tests on the edge cases of every detector | `models/*/schema.yml`, `unit_tests.yml` |
| Failing rows stored for inspection | `store_failures` in `marineflow_dq` |
| One row of health metrics per day | `dq_daily_metrics` |

Measured on the production data of the 2026-10-02 run (1,264,863 Bronze positions), before and after the redesign:

| | Before | After |
|---|---|---|
| Silver rows | built per micro-batch, replays included | 1,263,864 rebuilt from Bronze: Bronze minus exactly its 999 replay duplicates |
| Duplicates in Silver | 981 | 0 |
| Positions without a flag state (65-code MID table) | 21.9% | 0.15% (291 codes) |
| Heading changes over 180° (impossible: the old delta did not wrap around) | present | 0 |
| "Sudden speed changes" in the test sample that were SOG glitches | counted as behaviour | 501 of 634 reclassified as `SOG_GLITCH` |
| False AIS gaps spanning our own outages (two days after a pause) | 21,718 | 0, removed by the coverage model |

Production dbt build: 84 of 84 nodes passed on the full refresh; the incremental build that followed passed 76 with 2 expected warnings.

---

## Running it

Requirements: Docker with about 6 GiB for the stack (measured with five streams and maintenance; the old five-job layout needed about 9 GiB), a GCP project, `gcloud` Application Default Credentials, an aisstream.io API key.

```bash
cp .env.example .env                     # fill in the project, bucket and AIS_API_KEY

# 1. Infrastructure (once): bucket, datasets, BigLake connection and tables
cd infra/terraform && terraform init && terraform apply && cd ../..

# 2. Everything: Kafka, the five streams, lake-maintenance, Airflow, Prometheus, Grafana (15 services)
docker compose up -d

# 3. On a fresh lake, before the first BigLake table can be created, make every table Delta (writers stopped)
scripts/streams.sh stop
docker compose run --rm -e STREAM=init lake-maintenance
scripts/streams.sh start

# 4. The producer, on the host
cd ingestion/ais_producer && python main.py
```

- `scripts/streams.sh start|stop|status|logs [stream]`: graceful stop through the stop marker, restarts and OOM kills per stream ([scripts/README.md](scripts/README.md)).
- Rebuild Silver from Bronze: stop the Silver stream, then `docker compose run --rm -e STREAM="backfill silver_positions --date 2026-10-02" lake-maintenance`.
- dbt by hand: `cd transformation/dbt && ../../venv/bin/dbt build --target dev --profiles-dir .` writes to the `dev_*` datasets; Airflow uses `--target prod`.
- [FRESH_START.md](FRESH_START.md) is the full runbook from zero, with a check per layer.

| UI | Address |
|---|---|
| Airflow | `localhost:4080` |
| Grafana | `localhost:3000` |
| Prometheus | `localhost:9090` |
| Spark UI (bronze positions) | `localhost:4040` |

---

## Observability

- **Prometheus** scrapes each stream's driver (`:4040/metrics/prometheus`, one target per stream, hot alerts included) and `kafka-exporter`. Streams run with `spark.sql.streaming.metricsEnabled=true`, so input rate, processing rate and batch latency exist for each one.
- **Grafana** provisions four dashboards generated by code (`monitoring/grafana/generate_dashboards.py`; edit the script, rerun it, commit the JSON; a test fails on drift):

| Dashboard | Shows |
|---|---|
| **Overview** | Broker, streams up, positions per second, Bronze gap, alerts and dead letters, throughput, input vs processing rate, JVM heap |
| **Live traffic** | A map of the latest positions and the latest alerts, read straight from Kafka |
| **Spark streaming** | Per stream: input and processing rate, batch latency against the 30 s trigger, headroom |
| **Kafka** | Topics, partitions, messages per second, retention, raw vs Bronze |

- The rate charts are a sawtooth by nature: each stream writes once per 30-second batch and the feed itself arrives in bursts (136 to 400 messages per second around a 95/s average). A real anomaly is one tooth much taller or wider than the rest.
- There is no consumer-lag panel: Spark keeps its offsets in checkpoints, not in Kafka.

---

## Tests and CI

| Check | What it covers | Where |
|---|---|---|
| **280 unit tests** (`tests/`) | Transforms on real local Spark (Bronze rejects, Silver enrichment and dq flags, hot alert rules and state), Delta writes and idempotent replays, `run.py`, reference tables against the dbt marts, Terraform tables against the package paths, DAG and Compose wiring, Grafana JSON, `streams.sh`, and the numbers in this README and on the site | Local, CI |
| **1 Spark smoke test** (`tests/smoke/`) | The package in the project image: every transform, a backfill into Delta, `maintain --once` | Local, in the Spark image |
| **dbt** | `dbt parse` in CI; unit tests (`--select test_type:unit`); **76 data tests** after every hourly run | CI, Airflow |

```bash
pip install -r requirements-dev.txt
python -m pytest -q                      # needs Java 17 for the Spark tests; -m "not spark" skips them
```

CI (`.github/workflows/ci.yml`) runs on every push: Python 3.8 compatibility of the package (`vermin`), byte-compile, the full test suite with Spark, and `dbt parse` with the dbt version Airflow uses (`requirements-dbt.txt`: dbt-core 1.12.7, dbt-bigquery 1.12.4). `pages.yml` publishes `site/`.

---

## Known limits

- **Ports are points.** The gold layer uses the NGA World Port Index (a dbt seed, 2019 edition from BigQuery's public dataset): a position is in the nearest port within 5 km. That radius catches 62% of moored, stationary vessels on 2026-10-02 and 4% of cargo and tankers underway above 12 kn; terminals missing from the index, or anchorages farther out, count as outside ports. Silver still carries its own 15 port boxes, which no gold model reads.
- **Position and static reports only.** Class A (`PositionReport`, `ShipStaticData`) and Class B (`StandardClassBPositionReport`, `ExtendedClassBPositionReport`, `StaticDataReport`) are ingested; base stations, aids to navigation, safety messages and the other AIS types are not.
- **Coverage is what aisstream.io's terrestrial receivers hear.** A vessel far offshore goes silent for the feed, not necessarily for the world; the coverage model only removes gaps caused by our own outages.
- **The risk score is a documented heuristic.** Weights are a dbt var (gap by severity 5-15, port change +8, speed mismatch 15, over type limit 5, sudden speed change 2, loitering 3), capped at 100. Speed anomalies count once per episode (consecutive anomalous steps of one type), and the speed limit per vessel category is a dbt var calibrated on the data (`vessel_type_speed_limits`). On 2026-10-02 the top score is 87 and none reaches the cap (before episodes and calibrated limits, 21 vessels tied at 100). It is a lead to check, not a verdict.
- **A multi-day run is still pending.** The redesign ran on the 2026-10-02 data and short live runs; the 30-day window and erratic course over weeks have not been exercised.
- **Spark runs in local mode**, one container per stream. Production would use Dataproc or Kubernetes.
- **aisstream.io is in beta**, with no SLA. The producer retries with backoff.
- **Local credentials only.** Compose holds development defaults (Airflow Fernet key, admin login, database password) never to be reused.

---

## What was found and fixed

| Problem | Found by | Fix |
|---|---|---|
| A job killed between a batch's write and its checkpoint replayed it: 999 duplicate Bronze rows, 981 in Silver | Comparing Bronze with the input | Delta appends keyed by `txnAppId`/`txnVersion`, staging dedupe; Silver rebuilt to 1,263,864 rows |
| 21.9% of positions had no flag: the MID table had 65 codes | Measuring nulls per layer | The full ITU table, 291 codes (0.15%) |
| Heading changes over 180° | Distribution of the delta | Smallest angle, wraparound handled |
| Movement deltas restarted every micro-batch (first ping of each batch had no previous one) | Reading the Silver job | `int_position_steps`: the true previous ping across batches and days |
| 501 of 634 sudden speed changes were transponder misreadings | Comparing reported SOG with the track | `SOG_GLITCH`, excluded from the risk score; same gate in the hot path |
| Stuck transponders at 102.2 kn gave daily averages of 83-102 kn | First production build | `implausible_sog` flag, nulled in staging |
| 21,718 false AIS gaps spanning our own outages | First incremental run after a pause | `int_ingestion_hours` and `gap_observed` |
| Erratic course flagged ferries manoeuvring in harbour and heading flips of double-ended ferries | Reading the 498 flagged vessel-days | COG over measurable steps, underway, outside port zones |
| The risk score used `current_date()`: rebuilt history scored nothing | Rebuilding gold | One score per data day over its trailing window |
| Every Spark job wrote 200 small files per batch and Silver stalled | Live run | One file per partition per batch, 8 shuffle partitions, hourly OPTIMIZE |
| A crashed JVM left a living container that nothing restarted | Killing a stream's JVM | `init: true`: the container exits and Docker restarts that stream alone |
| A Parquet "compaction" that overwrote the path it read deleted the data | Reproducing it in the Spark image | Delta OPTIMIZE and VACUUM replaced it |

---

## Project structure

```text
marineflow/
├── ingestion/ais_producer/        # WebSocket → Kafka
├── processing/
│   ├── Dockerfile                 # Spark 3.5 image with the Kafka and Delta jars baked in
│   ├── spark-conf/                # metrics.properties, log4j2.properties
│   └── marineflow/                # config, reference, io, transforms (bronze, silver, hot), streams, maintenance, run.py
├── transformation/dbt/            # staging, intermediate, marts, singular tests, unit tests, macros
├── orchestration/dags/            # marineflow_pipeline.py
├── infra/terraform/               # iam, gcs, bigquery (BigLake tables and connection); compute is not wired
├── monitoring/                    # Prometheus config, Grafana provisioning and dashboard generator
├── scripts/streams.sh             # start, stop, status, logs of the streams
├── tests/                         # unit tests, processing/ (real Spark), smoke/
├── docs/img/                      # the diagrams in this README
├── site/                          # the project site (GitHub Pages); data.js generated by tools/refresh_data.py
├── docker-compose.yml             # 15 services
└── FRESH_START.md, CONTRIBUTING.md
```

*Stack: Python · Apache Kafka · Apache Spark · Delta Lake · Google Cloud Storage · BigQuery · dbt · Airflow · Terraform · Prometheus · Grafana · GitHub Actions*
