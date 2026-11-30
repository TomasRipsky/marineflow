# Fresh start: wipe everything and run the pipeline from zero

Use this for an end-to-end test on empty data. It **deletes data** in Kafka, in the GCS lake and in BigQuery, so read each block before you paste it. It is a runbook for the owner: nothing here is run for you, and no tool or assistant should run its destructive steps.

Every command runs from the repository root, in this order. Steps marked **DESTROYS** cannot be undone.

| Step | What | Destroys data? |
|---|---|---|
| 0 | Variables, Docker memory | no |
| 1 | Stop the producer, the streams and the DAG | no |
| 2 | Wipe Kafka and the local stream state | **yes** (local) |
| 3 | Wipe the lake and the checkpoints | **yes** (GCS) |
| 4 | Drop the dbt tables | **yes** (BigQuery) |
| 5 | Rebuild the image, initialise the empty lake | no |
| 6 | Terraform: (re)create the BigLake tables | no (review the plan) |
| 7 | Start the stack | no |
| 8 | Start the producer | no |
| 9 | Check every layer, then run the DAG | no |

---

## 0. Variables and Docker memory

```bash
export PROJECT=marineflow-489815
export BUCKET=marineflow-lake-marineflow-489815      # the full GCS_BUCKET name
```

The five streams and `lake-maintenance` measured about 6 GiB; with Kafka, Airflow and Grafana the stack needs roughly **9 GiB**, and Docker Desktop defaults to 7.75 GiB. When the VM runs out, the OOM killer ends a stream (Docker restarts it, `scripts/streams.sh status` shows `OOMKILLED true`). Set Docker Desktop -> Settings -> Resources -> **Memory: 11 to 12 GiB**, then check: `docker info --format '{{.MemTotal}}'` prints about 12 000 000 000.

## 1. Stop the producer, the streams and the DAG

Press Ctrl+C in the producer terminal. Then stop the five streams and `lake-maintenance` gracefully (each one stops between micro-batches, so nothing is cut half-written):

```bash
scripts/streams.sh stop
scripts/streams.sh status          # every row: exited
```

Pause the DAG so the scheduler does not run dbt against half-deleted data:

```bash
docker exec marineflow-airflow-scheduler airflow dags pause marineflow_pipeline
```

## 2. Wipe Kafka and the local stream state (DESTROYS, local)

The six topics live in the `kafka-data` volume. Deleting and recreating them resets every offset to 0:

```bash
for t in vessel-positions vessel-positions-bronze vessel-metadata vessel-metadata-bronze vessel-alerts dead-letter-queue; do
  docker exec marineflow-kafka /opt/kafka/bin/kafka-topics.sh --delete --topic "$t" --bootstrap-server localhost:9092
done
docker compose up -d kafka-init-topics
docker exec marineflow-kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092   # all six again
```

The hot alerts checkpoint (per-vessel state) and the maintenance state file are Docker volumes. A volume in use cannot be removed, so remove the stopped containers first:

```bash
docker compose rm -f stream-hot-alerts lake-maintenance
docker volume ls | grep -E 'hot-alerts-checkpoint-v2|stream-run'
docker volume rm marineflow_hot-alerts-checkpoint-v2 marineflow_stream-run
```

Use the exact names `docker volume ls` prints if your project folder gives them another prefix.

## 3. Wipe the lake and the checkpoints (DESTROYS, GCS)

Checkpoints must go together with the topics, otherwise the streams resume from offsets that no longer exist. Bronze, its rejects and Silver are Delta tables: delete each table folder whole (data files and `_delta_log/` together), never part of it.

```bash
gcloud storage ls gs://$BUCKET/          # look before you delete
gcloud storage rm --recursive gs://$BUCKET/bronze/ gs://$BUCKET/silver/ gs://$BUCKET/checkpoints/
gcloud storage ls gs://$BUCKET/          # no bronze/, silver/ or checkpoints/ left
```

The BigLake tables in `marineflow_bronze` and `marineflow_silver` now point at paths without a Delta log and fail to query until step 5 recreates the tables.

## 4. Drop the dbt tables (DESTROYS, BigQuery)

Intermediate tables and marts are incremental: left in place, the first run would merge new rows into old ones. Drop every table dbt built; the datasets themselves stay (`marineflow_gold` is Terraform's, the others are recreated by dbt if missing). The staging views in `marineflow_silver` are rebuilt by the DAG's `dbt_staging` task, so leave them.

```bash
for ds in marineflow_gold marineflow_intermediate marineflow_dq; do
  for t in $(bq ls --max_results 1000 --format=json "$PROJECT:$ds" | python3 -c 'import json,sys; print(" ".join(t["tableReference"]["tableId"] for t in json.load(sys.stdin)))'); do
    bq rm -f -t "$PROJECT:$ds.$t"
  done
  bq ls "$PROJECT:$ds"                     # should list no tables
done
```

Optionally clear the Airflow run history too: `docker exec marineflow-airflow-scheduler airflow dags delete marineflow_pipeline --yes`.

## 5. Rebuild the image and initialise the empty lake

Rebuild so the containers get the latest code, requirements and baked jars:

```bash
docker compose build stream-bronze-positions
```

BigQuery cannot create (or read) a BigLake table over a path without a `_delta_log`, so the six tables must exist as empty Delta tables before Terraform runs. `run.py init` creates every missing table empty with the writers' schema (it writes to the bucket; every writer must be stopped, which step 1 did):

```bash
docker compose run --rm --no-deps -e STREAM=init lake-maintenance
gcloud storage ls gs://$BUCKET/bronze/ gs://$BUCKET/silver/      # six table folders, each with _delta_log/
```

Re-running `init` changes nothing.

## 6. Terraform: (re)create the BigLake tables

```bash
cd infra/terraform
terraform plan          # read it
terraform apply         # after reviewing the plan
cd ../..
```

On a project that is already applied the plan usually only recreates the `bronze/.keep`, `silver/.keep` and `checkpoints/.keep` placeholder objects step 3 removed: the tables only point at paths, and the schema comes from the Delta log at query time. If a lake table is missing or broken, the plan creates it. If an external table must change format, provider 5.45.2 cannot update it in place (it sends the stored schema and the API refuses); replace it explicitly, for example `terraform apply -replace='module.bigquery.google_bigquery_table.lake["vessel_positions_clean"]'`. No data lives in the table, only the pointer.

## 7. Start the stack

```bash
docker compose up -d
docker compose ps
scripts/streams.sh status          # five streams and lake_maintenance running, OOMKILLED false
```

Every service should be `running` (`kafka-init-topics` and `airflow-init` exit after finishing, which is normal). Grafana downloads its Kafka plugin on first start; give it a minute.

## 8. Start the producer

In a new terminal, with the virtual environment active and `AIS_API_KEY` set in `.env`:

```bash
source venv/bin/activate
cd ingestion/ais_producer && python main.py
```

## 9. Check every layer

Give it two or three minutes, then walk the pipeline from front to back.

**Streams**: `scripts/streams.sh logs bronze_positions` shows a micro-batch every 30 s; `RESTARTS` in `scripts/streams.sh status` stays 0. Spark UI of the busiest stream: http://localhost:4040.

**Kafka** (offsets grow; the `-bronze` topics trail the raw ones a little):

```bash
for t in vessel-positions vessel-positions-bronze vessel-metadata vessel-metadata-bronze vessel-alerts dead-letter-queue; do
  echo "$t"; docker exec marineflow-kafka /opt/kafka/bin/kafka-get-offsets.sh --broker-list localhost:9092 --topic "$t" --time -1
done
```

`dead-letter-queue` should stay at or near 0. `vessel-alerts` fills only when a vessel breaks a rule.

**GCS**: new commits appear in each table's `_delta_log/` every 30 s:

```bash
gcloud storage ls "gs://$BUCKET/silver/vessel_positions/_delta_log/" | tail -3
```

**BigQuery** (BigLake tables read the Delta log, so only committed data is visible):

```bash
bq query --use_legacy_sql=false "SELECT COUNT(*) AS rows_, COUNT(DISTINCT mmsi) AS vessels FROM \`$PROJECT.marineflow_silver.vessel_positions_clean\` WHERE partition_date = CURRENT_DATE()"
bq query --use_legacy_sql=false "SELECT COUNT(*) FROM \`$PROJECT.marineflow_bronze.vessel_positions_raw\` WHERE partition_date = CURRENT_DATE()"
```

**Dashboards**: http://localhost:3000 (`admin` / `GRAFANA_ADMIN_PASSWORD`, default `marineflow_dev`). *Spark jobs up* reads 5 / 5.

**dbt**: the DAG skips dbt unless Silver has a file updated in the last two hours, so start it once Silver has data:

```bash
docker exec marineflow-airflow-scheduler airflow dags unpause marineflow_pipeline
docker exec marineflow-airflow-scheduler airflow dags trigger marineflow_pipeline
```

Follow the run at http://localhost:4080 (`admin` / `admin`). Every task should end green, `dbt_test` last (`dbt_source_freshness` is a side task and may warn without blocking). The first run builds every table from scratch; the next hourly run is the first incremental one, so check that it is green too.

Some marts legitimately stay empty or small in the first hours: dark events need a vessel silent for two hours while the pipeline itself was ingesting, loitering needs three hours in one spot, erratic course needs ten sharp turns in a day, and the risk score uses a 30-day window. A red task is a failure; an empty table is not.

## What to test on top

- **Exactly-once**: stop one Silver stream with `scripts/streams.sh stop silver_positions`, start it again, and check that Silver has no duplicate `(mmsi, event_timestamp)` (query in `docs/plans/at-least-once-duplicates.md`).
- **Crash recovery**: Docker restarts a crashed stream alone and it resumes from its checkpoint (`RESTARTS` grows by one, the other streams keep moving).
- **Maintenance**: after an hour, `scripts/streams.sh logs lake_maintenance` shows a completed cycle (OPTIMIZE of the two newest partitions). VACUUM deletes nothing during the first 7 days.

## If something goes wrong

| Symptom | Likely cause |
|---|---|
| A stream crashes at start with an offsets or checkpoint error | Topics and checkpoints were not wiped together. Repeat steps 2 and 3 (and 5), then start it again |
| A stream refuses to start: Parquet without a `_delta_log` | Something wrote plain Parquet into a lake path. Find out what before touching it; `run.py init` converts Bronze Parquet in place |
| `terraform apply` fails creating a lake table | The path has no Delta log yet: run step 5 first |
| `docker volume rm` says the volume is in use | A container still uses it: `docker compose rm -f stream-hot-alerts lake-maintenance` first |
| A stream exits at once after `docker compose up -d` | Its stop marker is still on the `stream-run` volume (a forced stop left it). `scripts/streams.sh stop <stream>` removes it, then start it again |
| `RESTARTS` keeps growing with `OOMKILLED true` | The Docker VM is too small: step 0 |
| Bronze output flat at `cap / 30` messages/s and Silver lagging | The micro-batch cap is below the feed rate. Check `docker exec marineflow-stream-bronze-positions env \| grep MAX_OFFSETS`; a changed value needs `docker compose up -d <service>` |
| The DAG run ends after the first task with everything skipped | Silver has no file from the last two hours. Check the streams and the producer |
| A stream's first batch after a restart is far slower than 30 s | Expected: it is catching up on what the topic buffered while it was down |
