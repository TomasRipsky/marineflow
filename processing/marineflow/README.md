# marineflow (Spark processing package)

Five streams, one entry point, one copy of every shared piece. Each stream runs in its own process:

```bash
spark-submit <flags> /opt/spark/processing/marineflow/run.py <stream>     # PYTHONPATH=/opt/spark/processing
spark-submit <flags> /opt/spark/processing/marineflow/run.py backfill silver_positions [--date YYYY-MM-DD]
```

Streams: `bronze_positions`, `bronze_metadata`, `silver_positions`, `silver_metadata`, `hot_alerts`.
A stream stops cleanly between micro-batches when `${STOP_MARKER_DIR:-/opt/spark/run}/<stream>.stop` exists
(or on SIGTERM) and exits 0; it does not start while that marker exists.

## Layout

Dependencies point one way: `run -> streams -> (io, transforms) -> reference`.

| Folder / file | What lives there | Rule |
|---|---|---|
| `config.py` | every environment variable, read once into frozen dataclasses | the only place that reads the environment |
| `logging.py`, `spark.py` | structlog setup, the SparkSession (GCS connector, committer, metrics) | |
| `reference/` | AIS sentinels and codes, MID -> flag, ship types, ocean regions and ports, detection thresholds | plain Python, imports nothing from the package |
| `io/` | Kafka source/sinks, Parquet append/read | knows formats, nothing about AIS |
| `transforms/` | `bronze/`, `silver/`, `hot/`: DataFrame in, DataFrame out | no I/O, no environment, lazy `pyspark` imports |
| `streams/` | one file per stream: source, transforms, sinks, checkpoint; `batch.py` is the shared `foreachBatch` wrapper | explicit wiring, nothing else |
| `run.py` | start-up, backfill, graceful stop | |
| `maintenance/` | `compact_silver.py` (run by hand) | |

## Where a change goes

| I want to... | Change |
|---|---|
| fix a reference value (port, flag, ship type, threshold) | `reference/` |
| parse or validate a raw message differently | `transforms/bronze/` |
| add a Silver column | `transforms/silver/` + Terraform external schema + `tests/test_schema_alignment.py` |
| change an alert rule | `transforms/hot/` (shared thresholds: `reference/detection.py` and the dbt vars) |
| read or write a new place or format | `io/` |
| add a stream | a file in `streams/` + its entry in `streams/__init__.py` + a Compose service |
| change a rate cap, path or topic | `config.py` (+ `.env.example`) |

The code runs on Python 3.8 (the Spark image). Tests: `tests/processing/` (`-m "not spark"` skips the ones that need Java).
