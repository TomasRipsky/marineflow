# Processing redesign: one package, one process per stream, clear layers

Status: **implemented (2026-11-30)**; see section 11, "Outcome". Date: 2026-11-23. Sections 1-9 describe the plan as it was
approved; where the outcome differs, section 11 wins. Paths to the old jobs, `jobs.sh` and the fallback are history.

## 1. Intent

MarineFlow works end to end, but its streaming code is five scripts of 230-500 lines that each repeat the same
skeleton (config, logger, Spark session, Kafka read, `foreachBatch`, writes, `main`) around their transformations.
The cost is understanding. A newcomer cannot see at a glance what each layer does, where a given transformation
lives, or where a new one should go. The skeleton is copied five times. Tests cannot import the jobs and pull code
out with `ast`.

The goal is a structure where **every kind of change has one obvious home**, so a team picking the project up knows
where to work. There is **one copy of every piece of shared code**, and each stream **keeps running in its own
process**, so a failing stream is restarted on its own without touching the others.

An earlier draft merged the streams into two Spark applications to save memory. The owner rejected it: one shared
JVM is a shared failure domain (an OOM or a driver crash stops every stream), and restarting everything because one
part failed is not how streaming jobs are run in practice. Memory is addressed by sizing each process (section
5.4), not by coupling them.

The owner wants the old jobs kept untouched as a fallback until the new code is accepted. The two versions
**never run at the same time**. Once the new one is accepted, a cleanup removes the old code and the project is
closed.

## 2. Goals, non-goals, anti-goals

Goals
- A Python package `processing/marineflow/` organised by responsibility (config, reference data, I/O,
  transformations per layer, stream wiring, one entry point).
- One generic entry point that runs a stream by name (`run.py silver_positions`): five processes, five
  containers, each restarted on its own, with no start-up code repeated.
- **Identical behaviour** to the current jobs in the first delivery, proven by tests, so any later difference is a
  deliberate change and not a porting slip.
- Switching to the new code, and back, without duplicated or lost data.
- A layer map document that answers "where do I make this change?".
- Transformations tested directly with real Spark in CI.

Non-goals (here; they get their own designs, and the new layout gives each one a known home)
- The data-quality fixes from the 2026-11-22 audit (heading wraparound, full MID table, dark-event cutoff,
  loitering sessions, speed gating, `max()` on text). They land after parity is proven, in `transforms/` and dbt.
- Delta Lake / Iceberg. The sink is isolated in `io/` so this becomes a change in one place.
- Moving to the cloud / 24/7 hosting.

Anti-goals: things that make this a failure even if it runs
- A generic, config-driven engine (YAML flows) where the data path is hidden. Wiring stays explicit Python.
- Touching `processing/spark_streaming/` before cleanup: the fallback must keep working exactly as it does today.
- Both versions running at once on the same checkpoints.
- Coupling streams so that one failure stops or restarts the others.
- Changing output paths, topics, column names or partitioning: BigQuery, dbt, Grafana and the site must not notice
  the switch.

## 3. Constraints

- The Spark image (`apache/spark:3.5.0`) runs **Python 3.8**: no `list[str]`, no `match`, no `|` in types.
- PySpark imports stay **inside functions**, and nothing runs at import time (no `load_dotenv()` at module level),
  so pure-Python tests can import any module without PySpark.
- Spark runs in `local[N]` mode inside one container per stream; the package reaches the Python workers through
  `PYTHONPATH=/opt/spark/processing` (`./processing` is already mounted there).
- GCS and BigQuery are the real project. Docker memory is the owner's setting (11-12 GiB).
- Repository rules hold: English everywhere, numbers in README/site are tested, a branch per change.

## 4. Approaches considered

| | Approach | Trade-off | Decision |
|---|---|---|---|
| A | **Package split by responsibility**, explicit wiring per stream | More files than today, each small and single-purpose | **Chosen by the owner** |
| B | Config-driven engine: YAML declares source → transforms → sink | Looks like a framework; the real flow is hidden in YAML, harder to debug; overkill for 5 streams | Rejected |
| C | Keep one script per job, move the repeated skeleton to a shared module | Cheapest, but transformations stay mixed with start-up code; does not answer "where do I work?" | Rejected |

How it runs, decided separately:

| | Runtime | Trade-off | Decision |
|---|---|---|---|
| 1 | **One process per stream**, same code, `run.py <stream>` | Isolated failures, per-stream restart and scaling; about 9 GiB as today | **Chosen by the owner** |
| 2 | Two Spark apps (`lake` with 4 streams, `hot`) | About half the memory, but one OOM or driver crash stops 4 streams and a restart restarts all of them | Rejected: shared failure domain |
| 3 | One app with a listener that restarts only the failed query | Isolates query errors, not JVM failures (OOM, driver crash); more custom code to own | Rejected |

## 5. Design

### 5.1 Layout

```
processing/
  spark_streaming/            # OLD jobs. Untouched until cleanup (fallback).
  marineflow/                 # NEW package
    README.md                 # how the package is organised (short; links to docs/layers.md)
    config.py                 # every environment variable, read once, typed, validated
    logging.py                # structlog setup (one place)
    spark.py                  # SparkSession builder (GCS connector, committer, metrics)
    reference/                # static lookups: no Spark, no I/O
      ais.py                  #   AIS sentinels (SOG 102.3, COG 360, heading 511), nav status codes
      flags.py                #   MID -> flag state
      vessel_types.py         #   AIS ship type -> category
      geography.py            #   ocean regions, port zones
    io/                       # where data enters and leaves; no business logic
      kafka.py                #   read_stream(topic, ...), write_batch(df, topic, key_col)
      gcs.py                  #   append_parquet(df, path, partition_cols)
    transforms/               # pure functions: DataFrame in -> DataFrame out; no I/O, no config reads
      bronze/positions.py     #   extract_fields, validate, add_partition_and_lineage
      bronze/metadata.py
      silver/positions.py     #   rename_fields, deduplicate, enrich_geospatial, movement_deltas, to_silver
      silver/metadata.py
      hot/alerts.py           #   per-vessel state machine (process_vessel, haversine, clean_sog)
    streams/                  # one file per stream: source + transforms + sinks + checkpoint, nothing else
      batch.py                #   shared foreachBatch wrapper: batch id, counts, timing, log lines
      bronze_positions.py
      bronze_metadata.py
      silver_positions.py
      silver_metadata.py
      hot_alerts.py
    run.py                    # the only entry point: `run.py <stream>`; validate config, build session,
                              #   start that stream, handle graceful stop
    maintenance/
      compact_silver.py       # moved copy of the compaction (until Delta replaces it)
```

**Which folder a change goes in** (this table also goes into `docs/layers.md`):

| I want to… | Folder |
|---|---|
| Add or fix a reference value (a port, a flag, a ship type) | `reference/` |
| Change how a raw message is parsed or validated | `transforms/bronze/` |
| Add a cleaned or enriched column | `transforms/silver/` (+ Terraform schema + `test_schema_alignment`) |
| Change an alert rule | `transforms/hot/` |
| Read from or write to a new place / format (Delta) | `io/` |
| Add a new stream | new file in `streams/` + its name in the registry + one Compose service |
| Change a rate cap, a path, a topic | `config.py` (+ `.env.example`) |
| Analytics / detection over history | dbt (section 5.8) |

### 5.2 Rules each block follows

- `reference/`: plain Python data and helpers. Imports nothing from the package.
- `transforms/`: takes DataFrames and plain values (e.g. a batch id); returns a DataFrame. No `os.getenv`, no
  reads, no writes, no logging of business events. This is what makes them testable.
- `io/`: knows formats and options (`failOnDataLoss`, `maxOffsetsPerTrigger`, committer); knows nothing about AIS.
- `streams/`: explicit wiring, typically 40-60 lines. A reader sees the whole path of one stream in one file.
- `run.py`: start-up only: config validation, session, start the named stream, wait, stop cleanly.
- Dependencies point one way: `run → streams → (io, transforms) → reference`; `config` is passed in, never
  imported by `transforms/`.

### 5.3 A stream, concretely

```python
# streams/silver_positions.py  (sketch, Python 3.8)
NAME = "silver_positions"                        # queryName: Grafana metric names depend on it

def start(spark, cfg):
    source = kafka.read_stream(spark, cfg.kafka, topic=cfg.topics.positions_bronze,
                               max_offsets=cfg.rates.silver_positions)
    parsed = kafka.parse_json(source, silver_positions.bronze_schema())

    def write(df, epoch_id):
        with batch.run(NAME, epoch_id) as b:      # batch id, counts, timing, log lines
            out = silver_positions.to_silver(df, silver_batch_id=b.id)
            gcs.append_parquet(out, cfg.paths.silver_positions, ["partition_date"], coalesce=2)
            b.written(out)

    return (parsed.writeStream.queryName(NAME)
            .foreachBatch(write)
            .option("checkpointLocation", cfg.checkpoints.silver_positions)
            .trigger(processingTime="30 seconds")
            .start())
```

`hot_alerts` is stateful (`applyInPandasWithState`), not `foreachBatch`; its stream file wires that directly
instead of forcing it into the batch wrapper.

### 5.4 Running: one process per stream, one entry point

Every stream runs in **its own Spark process and container**, as today, so the failure domains stay separate. An
OOM, a crash or a bad batch in one stream stops only that stream. What changes is that the five processes run
**the same code**: `run.py <stream>` looks the name up in a registry (`streams/__init__.py`:
`{"silver_positions": silver_positions.start, ...}`), so the skeleton exists once.

| Stream | Container (new) | Master | Driver memory (start; set from G3) |
|---|---|---|---|
| bronze_positions | `stream-bronze-positions` | `local[2]` | 1g |
| silver_positions | `stream-silver-positions` | `local[2]` | 1g |
| bronze_metadata | `stream-bronze-metadata` | `local[2]` | 512m |
| silver_metadata | `stream-silver-metadata` | `local[2]` | 512m |
| hot_alerts | `stream-hot-alerts` | `local[2]` | 1g |

- **Supervision by Docker, per stream.** Each service runs `spark-submit ... run.py <stream>` as its **command**
  (not `sleep infinity` + `docker exec`) with `restart: unless-stopped`. If a stream exits, Docker restarts that
  container only, and it resumes from its checkpoint. This replaces the restart loop in `scripts/jobs.sh`. The
  submit flags live in one place (an `x-stream` YAML anchor in Compose), not five copies.
- **The services sit under a Compose profile `streams`**, so a plain `docker compose up -d` does not start them.
  The old five services are not modified.
- **Memory stays roughly where it is today** (about 9 GiB in all). That is the price of isolation, and the owner
  accepted it. The new code trims it where it is free: driver memory per stream from the table above and no idle
  `sleep infinity` containers in the new layout. (`local[1]` for the metadata streams was tried and measured too
  slow: 25-45 s per 30 s batch.) Measured in the first live run: about 6 GiB for the five streams and maintenance. G3 reports the
  measured figures, taken from `docker stats` and not from the driver heap, because the Python workers in
  `local[N]` live outside it.
- **Grouping is possible, not default.** `run.py` accepts several names (`run.py bronze_metadata silver_metadata`)
  for a host that is short of memory. That choice is made in deployment, not in code. Default and documented:
  one stream per process.

### 5.5 Switching over and back: reuse the checkpoints (historical)

> Historical. The switch-over happened; the old jobs were then deleted, so there is no rollback path (they would
> write Parquet into the Delta tables). Silver and hot alerts ended up on new checkpoints (`silver_*_v2`,
> `hot_alerts_v2`) because their output and state changed; see section 11.

Each new stream points at **the same checkpoint location and the same Kafka subscription** as its old
job:

| Stream | Checkpoint (unchanged) |
|---|---|
| bronze_positions | `gs://<bucket>/checkpoints/bronze_positions_kafka` |
| bronze_metadata | `gs://<bucket>/checkpoints/bronze_metadata` |
| silver_positions | `gs://<bucket>/checkpoints/silver_positions_kafka` |
| silver_metadata | `gs://<bucket>/checkpoints/silver_metadata_kafka` |
| hot_alerts | `/opt/spark/checkpoints/hot_alerts` on the same Docker volume |

Structured Streaming allows changing the code inside `foreachBatch` and stateless transformations between restarts;
it does not allow changing the subscribed topics, and for `hot_alerts` the state schema and grouping key must stay
the same. Under those rules:

- **Switch to new:** stop the old jobs (`scripts/jobs.sh stop`), start the new streams. They resume from the last
  committed offsets: no gap, no replay beyond the normal at-least-once window. The switch can even go one stream
  at a time, because every stream owns its own checkpoint.
- **Roll back:** stop the new streams, start the old jobs. Same property in reverse.
- **Guard:** a new script `scripts/streams.sh start|stop|status|logs [stream]` refuses to start a stream while the
  old job with the same checkpoint is running, and `jobs.sh` gets the mirror check. This is the only edit to old
  tooling. It enforces the "never at once" rule, because two processes writing the same checkpoint corrupt it.

This compatibility is an assumption until gate G2 proves it. The old jobs derive every path from `GCS_BUCKET` and
cannot be edited, so G2 does not run an old job on a scratch checkpoint. Instead (builder's call, recorded here):

1. Copy the real checkpoint directories to a local scratch folder (`gcloud storage cp -r`, read-only on GCS).
2. Run each new GCS stream against those copies, with outputs redirected to a local scratch path and its Kafka
   sink to scratch topics in the local broker (reading the real input topics is harmless: offsets live in the
   checkpoint copy).
3. Pass: each stream's first batch starts exactly at the end offsets of the last committed batch in the copied
   checkpoint.

This needs `config.py` to allow the checkpoint root and the output root to be overridden independently
(`CHECKPOINT_ROOT`, `OUTPUT_ROOT`, defaulting to `gs://<GCS_BUCKET>/...`). The old jobs never had that.

**Stopping cleanly.** `SIGTERM` can cut a batch after its write and before its commit, and that batch is then
replayed (the known at-least-once window). `run.py` adds a graceful stop: `scripts/streams.sh stop [stream]`
touches a stop marker per stream, and `run.py` checks it between batches, calls `query.stop()` and exits 0 (so
Docker's `unless-stopped` does not count it as a crash once the container is stopped). A forced stop
after a timeout stays as a fallback. Pass criterion for G2/G4: no replay after a graceful stop. At most one batch
per stream after a forced one.

### 5.6 Configuration

`config.py` reads every variable once into frozen dataclasses (`KafkaConfig`, `Paths`, `Checkpoints`, `Rates`, ...)
with the **same variable names and defaults** as today (`GCS_BUCKET`, `KAFKA_BOOTSTRAP_SERVERS`,
`BRONZE_MAX_OFFSETS_PER_TRIGGER`, `SILVER_MAX_OFFSETS_PER_TRIGGER`, `METADATA_MAX_OFFSETS_PER_TRIGGER`,
`BRONZE_METADATA_MAX_OFFSETS_PER_TRIGGER`, `KAFKA_STARTING_OFFSETS`, `HOT_ALERTS_CHECKPOINT_DIR`, ...), so `.env` needs
no change. `validate()` fails at start-up with every missing value listed, not one at a time.

### 5.7 Observability

- One process per stream keeps today's monitoring model: one Prometheus target per stream with its `job_role` /
  `entity` labels, and panels grouped `by (job)`. The dashboards need no regrouping.
- **Monitoring must survive a rollback until cleanup.** Prometheus keeps the four old targets and adds one per new
  container, with the same labels. The targets of whichever layout is stopped show down. `hot_alerts` gains a
  target and metrics it never had. `spark.sql.streaming.metricsEnabled=true` is set in `spark.py`, not left to the
  submit command. Block 4 removes the old targets.
- `generate_dashboards.py`: the job regexes accept both name families, "Spark jobs up / 4" counts the five streams
  in either layout, and the JSON is regenerated (never hand-edited) with `test_grafana_dashboards.py` updated.
- Log lines keep today's fields (`epoch`, `batch_id`, `rows_read`, `rows_written`, `duration_ms`) and add `stream`.

### 5.8 dbt: same idea, separate block

Rename folders to the standard dbt layout without changing any table name or dataset:

```
models/staging/        stg_vessel_positions (as today)
models/intermediate/   int_* : reusable per-vessel steps (ordered positions with lag/lead) shared by detectors
models/marts/          today's gold models (dataset stays marineflow_gold via +dataset)
```

Plus a short `transformation/dbt/README.md` that says which model answers which question. Data-quality fixes are
not part of this block.

### 5.9 Tests

- New `tests/processing/` imports the package directly. No `ast` extraction for new code.
- **Real Spark in CI:** add `pyspark==3.5.0` to `requirements-dev.txt` and a Java step in `ci.yml`; transform tests
  run on a local SparkSession (marked `spark`, skippable locally with `-m "not spark"`).
- **Parity test (gate G1):** feed the same fixture batches through the old functions and the new ones, and assert
  equal DataFrames (ignoring generated batch ids and processing timestamps). Runs in the Spark image like the smoke
  tests, because the old modules need the image's environment. Fixtures are synthetic and built to hit the edge
  cases (sentinels, nulls, duplicates, (0,0), short MMSI, all ship types). No real MMSIs are committed.
- Existing tests keep running against the old jobs until cleanup. `test_readme.py` / `test_site.py` counts get
  updated as usual.

## 6. Delivery blocks and gates

> Blocks 0-4 are done. The G4 rollback drill became moot once Delta replaced Parquet (section 10) and block 4 removed
> the old jobs.

| Block | Content | Done when |
|---|---|---|
| 0 | `docs/layers.md`, package skeleton, `config`, `logging`, `spark`, `reference/` (copies, same values; the hot path's 102.3 now comes from `reference/ais.py`) | Imports clean on 3.8; unit tests for config and reference |
| 1 | `transforms/` ported with identical behaviour; pyspark in CI | **G1** parity test green |
| 2 | `io/`, `streams/`, `run.py`, five Compose services under profile `streams`, `scripts/streams.sh` + guard, Prometheus/Grafana | **G2** checkpoint compatibility on local copies of the real checkpoints (section 5.5). **G3** live run of at least 1 h on the real feed: offsets advance, Bronze/Silver row counts per hour in line with before, DAG green, no OOM kill, memory reported (5.4), and one stream killed on purpose restarts alone while the others keep their offsets moving. **G4** rollback drill: graceful stop of the new streams, then the old jobs resume with no replay |
| 3 | dbt `intermediate/` + `marts/` reorg and README | `dbt parse`, then one DAG run green (owner runs dbt; it writes to the real dataset) |
| 4 | Cleanup, after the owner accepts: delete `processing/spark_streaming/`, the five old services, `jobs.sh`, the `ast` helpers; move the smoke tests; update README, diagrams, site counts, `FRESH_START.md`, `CLAUDE.md` | All checks green; nothing references the old paths |

Each block is its own branch and merge. Blocks 0-2 are the redesign. The audit's data fixes and Delta follow as
their own designs, now each in a known folder.

## 7. Hardening the new structure makes cheap (follow-ups, not in blocks 0-2)

These are behaviour changes, so they come after parity, each with its test:
- `failOnDataLoss` configurable, **default true**: Kafka keeps 7 days on one broker; today a job stopped longer
  than that skips data silently.
- Move the `hot_alerts` checkpoint to GCS like the others (copy the directory once; Spark checkpoints are portable
  files).
- A Bronze reject output (quarantine with a reason) instead of counting dropped rows in a log line.
- Incremental dbt cutoffs driven by input partitions, not by the max of the model's own output.

**Single points of failure this redesign does not remove** (stated so nobody assumes otherwise):
- **Kafka is one broker with replication factor 1.** Every stream depends on it. It is the largest remaining
  single point of failure. The fix is three brokers or a managed Kafka, which belongs to the hosting decision.
- **The producer** is one process on the host; if it stops, data stops (Kafka absorbs nothing it never received).
- **One machine** runs everything. Separate processes protect against a failing stream, not against the host.

## 8. Left to the builder

- Exact dataclass shapes in `config.py` and the `batch.run` helper API.
- Whether `kafka.parse_json` lives in `io/` or `transforms/` (it is format, so `io/` is the default).
- Cores per stream (start from the table in 5.4; give `silver_positions` more if G3 shows it falling behind).
- Driver memory figures, set from G3 measurements.

## 9. Decisions of 2026-11-29: scope widened, interface contracts

The owner asked for every change at once, built in parallel, with the final structure in place at the end
(including cleanup). That overrides sections 2 and 6 where they differ:

- The audit's data fixes are **in scope** and are built straight into the new package. The old jobs stay
  untouched as a fallback until the end-to-end check passes. Then block 4 removes them.
- Parity (G1) is replaced by **one test per deliberate change**, plus equality on every column that the fixes do
  not touch.
- dbt: folder reorg **and** shared per-vessel logic extracted to `intermediate/`, covered by dbt unit tests.
- Silver changes schema, so Silver and gold are **rebuilt** from Bronze (or a fresh start: the owner decides) before
  the final live run. Silver checkpoints therefore start fresh as well (`*_v2` paths).
- Class B AIS messages stay out of scope and are documented as a coverage limit.

The three parallel tracks code against the contracts below. A change to a contract goes back through the
integrator, never one track alone.

### C1. Stream names and entry point
`bronze_positions`, `bronze_metadata`, `silver_positions`, `silver_metadata`, `hot_alerts`.

Command:
`spark-submit <flags> /opt/spark/processing/marineflow/run.py <stream>`, with `PYTHONPATH=/opt/spark/processing`.

Backfill: `run.py backfill silver_positions|silver_metadata [--date YYYY-MM-DD]` (batch, Bronze Parquet → Silver).

Graceful stop: `run.py` stops when the marker file `${STOP_MARKER_DIR:-/opt/spark/run}/<stream>.stop` exists,
then exits 0. Checkpoints:

| Stream | Checkpoint |
|---|---|
| bronze_positions, bronze_metadata | unchanged (section 5.5) |
| silver_positions, silver_metadata | `<checkpoint root>/silver_positions_v2`, `<checkpoint root>/silver_metadata_v2` |
| hot_alerts | `hot_alerts_v2` on its volume |

### C2. Silver schema changes
Every other column stays as it is.

`silver/vessel_positions`:
- `heading_change_degrees`: smallest angle between consecutive headings, 0-180.
- `speed_change_rate` is renamed **`speed_change_knots`** (absolute SOG difference to the previous ping).
- New `seconds_since_prev_ping` INT64.
- New `dq_flags` ARRAY<STRING>, values limited to:
  - `null_island`: lat = 0 and lon = 0.
  - `invalid_mmsi`: not 9 digits, or first 3 digits outside 201-775.
  - `implausible_sog`: SOG > 60 kn.
  - `unknown_flag`: valid MMSI, MID not in the ITU table.
  
  Rows are kept. Gold excludes `null_island` and `invalid_mmsi`.
- `flag_country`: from the full ITU MID table, ISO 3166-1 alpha-2, verified against a verbatim source.

`silver/vessel_metadata`:
- `imo_number` is null when "0" or when the IMO check digit fails.
- `draught` is null when 0.
- New `dq_flags` ARRAY<STRING>: `invalid_imo`, `draught_out_of_range` (draught ≥ 25.5 m).

Bronze rejects go to `bronze/vessel_positions_rejected` (and `bronze/vessel_metadata_rejected`): same columns plus
`_reject_reason` STRING. Each gets a BigQuery external table `marineflow_bronze.*_rejected`.

### C3. Detection thresholds shared by the hot path (Python) and gold (dbt vars)
Python: `marineflow/reference/detection.py`. dbt: `vars:` in `dbt_project.yml`. Same names, lower case in dbt.
A test asserts they are equal.

| Name | Value | Meaning |
|---|---|---|
| `MIN_PING_INTERVAL_SECONDS` | 30 | calculated speed only between pings at least this far apart |
| `MIN_JUMP_DISTANCE_M` | 100 | below this, displacement is GPS jitter |
| `POSITION_JUMP_KNOTS` | 60 | calculated speed above this is a position jump (bad data), not a vessel behaviour |
| `AIS_GAP_MINUTES` | 120 | silence that opens an AIS gap |
| `LOITER_MIN_SOG` / `LOITER_MAX_SOG` | 0.1 / 4.0 | loitering speed band |
| `LOITER_MIN_MINUTES` | 180 | minimum session length |
| `LOITER_SESSION_BREAK_MINUTES` | 60 | a silence this long ends a loitering session |
| `SUDDEN_SPEED_CHANGE_KNOTS` | 10 | SOG change between consecutive pings ≥ `MIN_PING_INTERVAL_SECONDS` apart |

### C4. Track ownership (no file is owned by two tracks)
- **Spark:** `processing/marineflow/**`, `tests/processing/**`, `tests/smoke/**` (new files only),
  `tests/test_schema_alignment.py`, `tests/test_reference_mappings.py`, `tests/test_ais_sentinels.py`,
  `tests/helpers.py`, `requirements-dev.txt`, `processing/spark_streaming/requirements.txt`, `.github/workflows/ci.yml`,
  `infra/terraform/**`.
- **Runtime:** `docker-compose.yml`, `.env.example`, `scripts/**`, `monitoring/**`, `tests/test_jobs_script.py`,
  `tests/test_grafana_dashboards.py`, new `tests/test_streams_script.py`.
- **dbt:** `transformation/dbt/**`, `orchestration/**`, `tests/test_pipeline_coherence.py`.
- **Integrator:** `README.md`, `CONTRIBUTING.md`, `CLAUDE.md`, `FRESH_START.md`, `docs/**`, `site/**`,
  `tests/test_readme.py`, `tests/test_site.py`, merges.

## 10. Decision of 2026-11-29: Delta Lake for Bronze and Silver (small files, atomic commits, idempotent writes)

**Problem, measured.** Each micro-batch writes new files every 30 s. One Silver day partition already held 922
files of about 80 KB, and a month would reach tens of thousands. Listing the bucket takes minutes, and BigQuery
reads more metadata than data. The hand-written compaction (`compact_silver.py`) was never run on the real bucket.

**Options considered**

| | Option | Trade-off | Decision |
|---|---|---|---|
| 1 | Longer triggers, bigger batches | Fewer files, but higher latency, and the problem grows anyway | Rejected |
| 2 | Plain Parquet + scheduled custom compaction | Our own commit protocol to own forever; readers can see a half-compacted state | Rejected |
| 3 | **Delta Lake tables + optimized writes + auto compaction + scheduled OPTIMIZE/VACUUM** | One more dependency, and BigQuery reads through a BigLake connection | **Chosen** |
| 4 | Apache Iceberg | Equivalent; Delta wins on idempotent `foreachBatch` writes (`txnAppId`/`txnVersion`), which closes the duplicates problem too | Rejected |

**Facts checked**
- `delta-spark` 3.2.0 requires `pyspark>=3.5.0,<3.6` and Python ≥ 3.6, so it fits the image (Spark 3.5.0, Python 3.8).
  3.2.1+ needs pyspark ≥ 3.5.3.
- Delta OSS 3.2 docs list optimized write (`spark.databricks.delta.optimizeWrite.enabled`), auto compaction
  (`spark.databricks.delta.autoCompact.enabled`), OPTIMIZE (bin-packing) and VACUUM.
- BigQuery reads Delta through BigLake external tables (`sourceFormat: DELTA_LAKE` plus a Cloud resource
  connection). The schema comes from the Delta log. `timestamp_ntz` is not supported, so timestamps stay
  `TimestampType`.

**Contracts (D1-D5)**
- **D1 Storage.** Bronze positions, Bronze metadata, the two `_rejected` tables, Silver positions and Silver metadata
  become Delta tables at the **same paths and the same partition columns**. Columns are unchanged (C2 still holds).
  The existing Bronze Parquet is converted in place with `CONVERT TO DELTA`, so raw history is kept. Silver is
  rebuilt with the backfill.
- **D2 Writes.**
  - Every `foreachBatch` Delta write uses `txnAppId=<stream name>` and `txnVersion=<epoch_id>`, so a replayed batch
    is skipped and the Delta tables get exactly-once writes.
  - The Bronze → Kafka write stays at-least-once; staging dedupe remains as a second line of defence.
  - Session confs: optimized write and auto compaction on, target file size 128 MB.
- **D3 Maintenance.**
  - A separate container `lake-maintenance` (decoupled from the streams) runs
    `run.py maintain` hourly: OPTIMIZE on recent partitions of every Delta table, and once a day VACUUM with
    7 days retention.
  - Delta's optimistic concurrency makes OPTIMIZE safe alongside streaming appends.
  - `maintenance/compact_silver.py` is removed.
- **D4 Warehouse.**
  - Terraform adds a `google_bigquery_connection` (cloud resource) and grants its service account read access to
    the bucket.
  - The six external tables become `DELTA_LAKE` BigLake tables with that connection.
  - The `partition_date=*` / `_temporary` workaround and its test go away: Delta readers only see committed files.
  - Table and dataset names do not change, so dbt is untouched apart from what the tests prove.
- **D5 Image.** The Kafka and Delta jars are baked into `marineflow-spark` at build time (no `--packages`
  download on every container start), and `delta-spark==3.2.0` is added to the image and dev requirements.

## 11. Outcome (2026-11-30)

Implemented on `integration/redesign`; measured findings are in the commit messages.

- **Runtime.** One container per stream plus `lake-maintenance`, all started by `docker compose up -d` (no profile).
  `init: true` makes the JVM a child of tini, so a crash ends the container and Docker restarts that stream alone
  (checked by killing the `bronze_metadata` JVM: it resumed from its checkpoint, the others did not restart).
  Graceful stop through `scripts/streams.sh stop`. Every stream `local[2]` (`local[1]` made the metadata streams
  take 25-45 s per 30 s batch); the six containers use about 6 GiB.
- **Lake.** Delta Lake as in section 10, with two changes found live: optimized writes and auto compaction are
  **off** in the streams (they added 20-50 s to every 30 s batch and Silver fell behind), and each batch writes
  one file per partition (`coalesce(1)`, `spark.sql.shuffle.partitions=8`; with the default 200, every batch wrote
  200 files). Hourly OPTIMIZE and daily VACUUM (168 h) in `lake-maintenance` keep file sizes in check.
  `txnAppId` includes a hash of the checkpoint location, so a recreated checkpoint cannot have its batches skipped.
- **Warehouse.** Six `DELTA_LAKE` BigLake tables through the connection `marineflow-lake`. The in-place format change
  failed (provider 5.45.2 sends the stored schema) and needed `terraform apply -replace`. On an empty lake
  `run.py init` must run before `terraform apply`: BigQuery cannot create a BigLake table without a Delta log.
- **Duplicates.** Silver duplicates went from 981 to 0 (exactly-once Delta appends + staging dedupe); Bronze -> Kafka
  stays at-least-once (`docs/plans/at-least-once-duplicates.md`).
- **dbt.** Per-target datasets (prod real, others prefixed), intermediate models `int_ingestion_hours`,
  `int_vessel_last_ping_daily`, `int_position_steps` (AIS gaps only over hours the pipeline observed), detectors and
  thresholds as vars equal to `reference/detection.py`, data-quality controls, staging nulls `implausible_sog`.
- **Cleanup.** Old jobs, services, `jobs.sh`, compaction script and their tests removed
  (`docs/plans/legacy-cleanup.md` lists the owner-side leftovers).
- **Still open.** A multi-day run (30-day risk window, erratic course over weeks, first effective VACUUM),
  hot-path threshold tuning on live data, a real port catalogue, AIS Class B messages.
