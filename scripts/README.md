# scripts/

## `streams.sh` - start, stop and watch the Spark streams

Each stream is a Compose service whose command is the `spark-submit` of `processing/marineflow/run.py <stream>`. Docker supervises it (`restart: unless-stopped`): a stream that dies is restarted and resumes from its checkpoint. `docker compose up -d` starts them with the rest of the stack; `streams.sh` starts, stops and inspects them one by one. Run it from the repository root.

| Stream | Service / container | Master, driver | Checkpoint |
|---|---|---|---|
| `bronze_positions` | `stream-bronze-positions` / `marineflow-stream-bronze-positions` | `local[2]`, 1g | `checkpoints/bronze_positions_kafka` |
| `silver_positions` | `stream-silver-positions` / `marineflow-stream-silver-positions` | `local[2]`, 1g | `checkpoints/silver_positions_v2` |
| `bronze_metadata` | `stream-bronze-metadata` / `marineflow-stream-bronze-metadata` | `local[2]`, 512m | `checkpoints/bronze_metadata` |
| `silver_metadata` | `stream-silver-metadata` / `marineflow-stream-silver-metadata` | `local[2]`, 512m | `checkpoints/silver_metadata_v2` |
| `hot_alerts` | `stream-hot-alerts` / `marineflow-stream-hot-alerts` | `local[2]`, 1g | `hot_alerts_v2` on the Docker volume `hot-alerts-checkpoint-v2` |
| `lake_maintenance` | `lake-maintenance` / `marineflow-lake-maintenance` | `local[1]`, 1g | none: `run.py maintain` (hourly OPTIMIZE, daily VACUUM), last VACUUM in `lake_maintenance.state` on the `stream-run` volume |

```bash
scripts/streams.sh start                     # all five and lake_maintenance (docker compose up -d <service>)
scripts/streams.sh start silver_positions    # only the streams you name
scripts/streams.sh status                    # state, restarts, OOM kills, memory
scripts/streams.sh logs hot_alerts           # follow one stream (no name: all of them); Ctrl+C stops watching
scripts/streams.sh stop                      # graceful stop of everything
scripts/streams.sh stop bronze_metadata      # graceful stop of one stream
```

### Graceful stop

`stop` touches `/opt/spark/run/<stream>.stop` (the shared volume `stream-run`, `STOP_MARKER_DIR` in the container). `run.py` sees it between batches, stops the query and exits 0, so no batch is cut between its write and its commit. The script waits for that exit, then runs `docker compose stop` (otherwise Docker would restart the stream) and removes the marker. After `STOP_TIMEOUT` seconds without an exit it stops the container anyway; the last batch may then be replayed.

A plain `docker compose stop` sends SIGTERM, which `run.py` also treats as a stop request, but Compose kills the container after `stop_grace_period` (60 s), so a slow batch can still be cut and replayed. Prefer `streams.sh stop`. A replayed batch adds nothing to the Delta tables (exactly-once appends); only the Bronze -> Kafka copy can repeat, and dbt staging deduplicates it.

`lake_maintenance` checks its marker between cycles, so a stop during an OPTIMIZE waits up to `STOP_TIMEOUT` and is then forced; that is safe, because an interrupted OPTIMIZE commits nothing.

| Variable | Default | Meaning |
|---|---|---|
| `STOP_TIMEOUT` | `120` | Seconds to wait for a graceful exit before a forced stop |

### Reading `status`

`STATE` is Docker's (`running`, `restarting`, `exited`), `RESTARTS` is Docker's restart count, `OOMKILLED` its out-of-memory flag, `MEMORY` what `docker stats` reports. A growing `RESTARTS` with `OOMKILLED true` means the Docker VM is too small: the streams plus Kafka, Airflow and Grafana need roughly 9 GiB (the six Spark containers measured about 6 GiB), and Docker Desktop defaults to 7.75 GiB (Docker Desktop -> Settings -> Resources -> Memory, 11-12 GiB on a 16 GiB Mac).

Prometheus scrapes the five streams (`stream-*` jobs with `job_role` / `entity` labels); Grafana's "Spark jobs up" reads `5 / 5` when all of them run. `lake_maintenance` has no target.

### What it does not do

- **It does not start the producer.** That one runs on the host: `cd ingestion/ais_producer && python main.py`.
- **It does not run the one-off commands** (`run.py init`, `backfill`, `maintain --once`): see `processing/marineflow/README.md`, "Running it".
- **It does not resize the Docker VM.** Raise its memory yourself (see above).
