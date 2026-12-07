# Legacy cleanup checklist

Everything to remove or rewrite after the switch to the new version (design
`docs/superpowers/specs/2026-11-23-processing-package-design.md`, block 4). Status on 2026-11-30: the repository side
is done; what is left is owner-side state (local files, GCS objects) and one tooling alignment. Delete this file once
the open items are closed.

## Code
- [x] `processing/spark_streaming/` removed (old jobs, `reference_data.py`, `compact_silver.py`, `diagnose_bronze.py`).
  Its requirements moved to `processing/requirements.txt`.
- [x] `processing/jars/spark-bigquery-with-dependencies_2.12-0.40.0.jar` removed; only the GCS connector remains.
- [x] `scripts/jobs.sh` and the old-job guard in `scripts/streams.sh` removed.
- [x] `tests/helpers.py` keeps only paths, `FakeState` and `local_spark`; tests that only checked old code
  (`test_jobs_script.py`, `test_compaction.py`, `test_ais_sentinels.py`) are gone; `test_reference_mappings.py` now
  checks the package against the dbt marts.
- [x] Old smoke tests removed; `tests/smoke/marineflow_package_smoke.py` is the only one.
- [x] Parity tests against the old jobs became behaviour tests with explicit expected values.

## Runtime
- [x] `docker-compose.yml`: the five old `spark-*` services, their `sleep infinity` entrypoints and the v1 hot-alerts
  checkpoint volume removed.
- [x] The `streams` profile removed: the five streams and `lake-maintenance` start with `docker compose up -d`.
- [x] `.env.example`: no variable nothing reads.
- [x] Prometheus scrapes only `stream-*`; the Grafana generator counts streams directly; JSON regenerated.

## Data and cloud
- [x] GCS / BigQuery test resources of the small-dataset validation deleted on 2026-11-29:
  `gs://marineflow-lake-marineflow-489815/test_redesign/`, the datasets `test_marineflow_bronze`,
  `test_marineflow_silver`, `test_marineflow_intermediate`, `test_marineflow_gold`, `test_marineflow_dq`, and the
  BigLake connection `US.test-marineflow-lake` with its bucket binding. (dbt's `test` target reads those datasets;
  recreate them before using it again.)
- [x] Silver rebuilt from Bronze by the backfill into Delta; Bronze Parquet converted in place by `run.py init`.
- [x] dbt unit tests run against `--target dev` / `test` only (per-target datasets), so they no longer leave
  `*__dbt_tmp*` tables in the production datasets.
- [x] **GCS old checkpoints** (owner may delete; nothing reads them since the streams use `*_v2`): (deleted 2026-11-30: `silver_positions_kafka`, `silver_metadata_kafka`)
  `gs://<bucket>/checkpoints/silver_positions_kafka/` and `gs://<bucket>/checkpoints/silver_metadata_kafka/`.
  Also any older leftovers if present: `checkpoints/bronze_positions`, `checkpoints/silver_positions`,
  `checkpoints/silver_metadata`, `pubsub-landing/`. Look with `gcloud storage ls` first; deletion is the owner's.
- [x] **GCS `gold/.keep` and `schemas/.keep`**: placeholder objects created by `infra/terraform/modules/gcs/main.tf` (removed from Terraform and destroyed 2026-11-30)
  (`gold_prefix`, `schemas_prefix`). Nothing in the code reads or writes `gold/` or `schemas/` (gold lives in
  BigQuery; schemas come from the Delta log). Removing them means deleting those two resources from Terraform and
  an `apply` (owner's call); harmless if left.
- [x] **Docker images no service uses** (old builds of `marineflow-spark`): `docker image prune` on the owner's machine. (the five old containers and the `hot-alerts-checkpoint` v1 and `spark-ivy-cache` volumes removed 2026-11-30; both images in use are kept)

## Owner's local files (never edited by tooling)
- [ ] **`.env` stale variables** nothing reads any more: `BRONZE_MAX_FILES_PER_TRIGGER`, `BQ_DATASET_BRONZE`,
  `BQ_DATASET_SILVER`, `SPARK_EXECUTOR_MEMORY`, `SPARK_TRIGGER_INTERVAL`, `MESSAGE_SOURCE`. The owner removes them.
- [x] **`COMANDOS VARIOS.txt`** still holds commands for the removed setup: `docker exec -it marineflow-spark-* ... (rewritten for the new setup 2026-11-30)
  spark-submit` of the old job scripts under `processing/spark_streaming/`, the `--packages` Kafka flag, the
  `compact_silver.py` `docker run`, and the old full reset. Replacements: `scripts/streams.sh`, the one-off commands
  in `processing/marineflow/README.md` ("Running it"), and `FRESH_START.md`.

## dbt
- [x] `models/gold/` moved to `models/marts/`; no old config keys in `dbt_project.yml`.
- [x] Old names (`speed_change_rate`, `GPS_SPOOFING`, `nearest_port`, `eez_*`) gone from SQL, tests and code.
- [x] **dbt version**: the local venv runs dbt-core 1.12.5 while CI and the Airflow image pin dbt-bigquery 1.8.2. (done 2026-11-30: dbt-core 1.8.7 + dbt-bigquery 1.8.2 in `requirements-dbt.txt`, CI and the Airflow image)
  Align them to one version.

## Documentation
- [x] `CONTRIBUTING.md`, `FRESH_START.md`, `scripts/README.md`, `CLAUDE.md`, the package and dbt READMEs rewritten
  for the new layout.
- [x] `docs/plans/at-least-once-duplicates.md` closed (Delta exactly-once writes + staging dedupe).
- [x] Design doc: outcome added; the fallback and switch-over sections marked historical.
- [x] `README.md`, `docs/img/*.svg`, `site/` and the counts in `tests/test_readme.py` / `tests/test_site.py`: (done)
  rewritten on a separate branch; tick once merged.
- [x] `graphify update .` after the merge, so the knowledge graph stops showing the old files. (done)

## Final check
- [x] `git grep -nE "spark_streaming|jobs\.sh|marineflow-spark-(bronze|silver|hot)|speed_change_rate|GPS_SPOOFING|spark-bigquery|BQ_DATASET_SILVER|nearest_port"` (only Spark's own metric names `*_spark_streaming_*` remain, in the Grafana queries)
  returns only intentional history (design doc, the plans in `docs/plans/`).
- [x] All checks in `CONTRIBUTING.md` pass. (2026-11-30: 259 tests, dbt parse, terraform validate, compose config, dashboards check)
- [ ] **Docker volume `marineflow_hot-alerts-checkpoint-v2`** (2026-12-07): replaced by `hot-alerts-checkpoint-v3` when the hot-path state gained the pending speed change and the alert cooldown. Remove on the owner's machine once the v3 stream runs: `docker volume rm marineflow_hot-alerts-checkpoint-v2`.
