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
- **File sizes.** Optimized writes and auto compaction are on, target 128 MB (`spark.py`). `run.py maintain`
  (the `lake-maintenance` service) OPTIMIZEs the two newest `partition_date` values of every table each hour and
  VACUUMs once a day with 168 h retention; the time of the last VACUUM is in
  `${STOP_MARKER_DIR}/lake_maintenance.state`. It stops on `lake_maintenance.stop`, between cycles.
- **Initialisation.** `run.py init`, with every writer stopped, makes all six tables Delta tables: Bronze still in
  Parquet is converted in place (`CONVERT TO DELTA`; only data files are added, `_SUCCESS` and `_temporary/`
  leftovers are not, and nothing is deleted), and a missing table is created empty with the writers' schema, so
  BigQuery can create its BigLake table before the first row. Re-running it changes nothing. A writer refuses
  to start on a path that holds Parquet without a `_delta_log` (VACUUM would otherwise delete those files).
- The Kafka and Delta jars are baked into the image (`processing/Dockerfile`), so `spark-submit` needs no
  `--packages`.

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
