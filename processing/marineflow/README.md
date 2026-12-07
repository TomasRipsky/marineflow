# marineflow (Spark processing package)

Five streams, one entry point, one copy of every shared piece. Each stream runs in its own process:

```bash
spark-submit <flags> /opt/spark/processing/marineflow/run.py <stream>     # PYTHONPATH=/opt/spark/processing
spark-submit <flags> /opt/spark/processing/marineflow/run.py backfill silver_positions [--date YYYY-MM-DD]
spark-submit <flags> /opt/spark/processing/marineflow/run.py maintain [--once]
spark-submit <flags> /opt/spark/processing/marineflow/run.py init
```

Streams: `bronze_positions`, `bronze_metadata`, `silver_positions`, `silver_metadata`, `hot_alerts`.
A stream stops cleanly between micro-batches when `${STOP_MARKER_DIR:-/opt/spark/run}/<stream>.stop` exists
(or on SIGTERM) and exits 0; it does not start while that marker exists.

## The lake is Delta Lake

Bronze, the two Bronze `_rejected` tables and Silver are Delta tables, at the paths and with the partition columns
the Parquet datasets had (design section 10). BigQuery reads them as BigLake tables, through the Delta log.

- **Exactly-once writes.** Every `foreachBatch` append carries `txnAppId=<stream>-<checkpoint hash>` and `txnVersion=<epoch id>`, and
  Delta skips a write whose version it has already committed, so a batch replayed after a crash adds nothing. The
  Bronze -> Kafka write stays at-least-once. A new checkpoint restarts the epochs at 0, so it needs an empty table.
- **Backfill** replaces the `partition_date` partitions it rebuilds, in one commit, and leaves the others alone:
  re-running it gives the same table. Silver metadata lands in today's partition, so stop `silver_metadata` first.
- **File sizes.** Each micro-batch writes one file per partition (`coalesce(1)` in `io/lake.py`), and
  `spark.sql.shuffle.partitions` is 8 (`spark.py`): with the default 200, every batch of ~3,000 rows wrote 200 tiny
  files and Silver stalled. Optimized writes and auto compaction are **off** in the streams: measured live, they
  added a fixed 20-50 s to every 30 s micro-batch and the Silver streams fell behind the feed. Compaction is left
  to `run.py maintain` (the `lake-maintenance` service), which OPTIMIZEs the two newest `partition_date` values of
  every table each hour (target 128 MB files) and VACUUMs once a day with 168 h retention; the time of the last
  VACUUM is in `${STOP_MARKER_DIR}/lake_maintenance.state`. It stops on `lake_maintenance.stop`, between cycles.
  Delta's optimistic concurrency makes OPTIMIZE safe while the streams append.
- **Initialisation.** `run.py init`, with every writer stopped, makes all six tables Delta tables: Bronze still in
  Parquet is converted in place (`CONVERT TO DELTA`; only data files are added, `_SUCCESS` and `_temporary/`
  leftovers are not, and nothing is deleted), and a missing table is created empty with the writers' schema, so
  BigQuery can create its BigLake table before the first row; a Delta table that lacks a column the writers now
  produce gets it added (`ALTER TABLE ... ADD COLUMNS`, nullable, old rows read null). The streams append without
  schema evolution, so after a writer gains a column, stop the writers and run `init` once before restarting them.
  Re-running it changes nothing. A writer refuses
  to start on a path that holds Parquet without a `_delta_log` (VACUUM would otherwise delete those files).
- **Order on an empty lake: `init`, then `terraform apply`.** BigQuery cannot create a BigLake table over a path
  without a `_delta_log`, so on a fresh bucket `run.py init` must run before Terraform creates the lake tables.
- **No Parquet writer may touch these paths.** The old jobs were deleted for that reason: there is no rollback.
- The Kafka and Delta jars (spark-sql-kafka 3.5.0, delta-spark 3.2.0) are baked into the image
  (`processing/Dockerfile`), so `spark-submit` needs no `--packages`; the GCS connector comes from `processing/jars/`.

## Running it

`docker compose up -d` starts the five streams and `lake-maintenance`; `scripts/streams.sh` stops them gracefully
(see `scripts/README.md`). The Compose services pass `$STREAM` to `run.py`, so the one-off commands reuse the
`lake-maintenance` service definition (same image, flags, credentials and volumes) in a throwaway container:

```bash
docker compose run --rm --no-deps -e STREAM=init lake-maintenance                       # writers stopped first
docker compose run --rm --no-deps -e STREAM="backfill silver_positions --date 2026-11-29" lake-maintenance
docker compose run --rm --no-deps -e STREAM="maintain --once" lake-maintenance
```

All three write to the real bucket: they are the owner's call. Stop the streams that write the tables concerned
first (`scripts/streams.sh stop ...`); for `init`, every writer.

| Setting | Value | Why |
|---|---|---|
| Master | `local[2]` for every stream, `local[1]` for maintenance | `local[1]` made the metadata streams take 25-45 s per 30 s batch |
| Driver memory | 1g (positions, hot alerts, maintenance), 512m (metadata) | measured about 6 GiB for all six containers |
| Trigger | 30 s, `maxOffsetsPerTrigger` 4000 (`*_MAX_OFFSETS_PER_TRIGGER`) | cap = value / 30 msg/s, above the ~95 msg/s feed |
| Checkpoints | `checkpoints/bronze_positions_kafka`, `bronze_metadata`, `silver_positions_v2`, `silver_metadata_v2`; hot alerts on the volume `hot-alerts-checkpoint-v3` | Silver and hot alerts got new paths when their source and state changed |

### Environment (`config.py`)

| Variable | Default | Read by |
|---|---|---|
| `GCS_BUCKET` | required (unless both roots below are set) | every GCS stream, maintenance |
| `GCP_PROJECT_ID` | required by `silver_positions` | |
| `OUTPUT_ROOT`, `CHECKPOINT_ROOT` | `gs://<GCS_BUCKET>`, `gs://<GCS_BUCKET>/checkpoints` | redirect outputs/checkpoints (tests, scratch runs) |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092` | |
| `KAFKA_STARTING_OFFSETS` | `earliest` | only for a new checkpoint |
| `KAFKA_TOPIC_POSITIONS`, `_METADATA`, `_POSITIONS_BRONZE`, `_METADATA_BRONZE`, `_ALERTS` | `vessel-positions`, ... | |
| `BRONZE_MAX_OFFSETS_PER_TRIGGER`, `BRONZE_METADATA_MAX_OFFSETS_PER_TRIGGER`, `SILVER_MAX_OFFSETS_PER_TRIGGER`, `METADATA_MAX_OFFSETS_PER_TRIGGER` | 4000 | hot alerts reads without a cap |
| `HOT_ALERTS_CHECKPOINT_DIR` | `/opt/spark/checkpoints/hot_alerts_v3` | |
| `PIPELINE_VERSION` | `dev` (Compose: `0.1.0`) | lineage column |
| `SPARK_MASTER` | `local[*]` (Compose sets it per service) | |
| `STOP_MARKER_DIR` | `/opt/spark/run` | stop markers, maintenance state |

`config.validate` lists every missing required variable at once and `run.py` exits 1.

## Layout

Dependencies point one way: `run -> streams -> (io, transforms) -> reference`.

| Folder / file | What lives there | Rule |
|---|---|---|
| `config.py` | every environment variable, read once into frozen dataclasses | the only place that reads the environment |
| `logging.py`, `spark.py` | structlog setup, the SparkSession (GCS connector, Delta, metrics) | |
| `reference/` | AIS sentinels and codes, MID -> flag, ship types, ocean regions and ports, detection thresholds | plain Python, imports nothing from the package |
| `io/` | Kafka source/sinks, Delta append/overwrite/read (`lake.py`) | knows formats, nothing about AIS |
| `transforms/` | `bronze/`, `silver/`, `hot/`: DataFrame in, DataFrame out | no I/O, no environment, lazy `pyspark` imports |
| `streams/` | one file per stream: source, transforms, sinks, checkpoint; `batch.py` is the shared `foreachBatch` wrapper | explicit wiring, nothing else |
| `run.py` | start-up, backfill, maintain, init, graceful stop | |
| `maintenance/` | `lake.py`: OPTIMIZE, VACUUM, CONVERT TO DELTA | |

## Where a change goes

| I want to... | Change |
|---|---|
| fix a reference value (port, flag, ship type, threshold) | `reference/` |
| parse or validate a raw message differently | `transforms/bronze/` |
| add a Silver column | `transforms/silver/` (BigQuery reads the schema from the Delta log) + dbt if it reads it |
| change an alert rule | `transforms/hot/` (shared thresholds: `reference/detection.py` and the dbt vars) |
| read or write a new place or format | `io/` |
| add a stream | a file in `streams/` + its entry in `streams/__init__.py` + a Compose service |
| change a rate cap, path or topic | `config.py` (+ `.env.example`) |

The code runs on Python 3.8 (the Spark image). Tests: `tests/processing/` (`-m "not spark"` skips the ones that need Java).
