# Legacy cleanup checklist

Everything to remove or rewrite once the new version has passed the end-to-end check (design
`docs/superpowers/specs/2026-11-23-processing-package-design.md`, block 4). Nothing here is removed before then:
the old jobs are the fallback. The finished cleanup leaves no file, service, variable, resource or document line
that belongs only to the old version. This file is deleted last, together with the design's fallback sections.

## Code
- [ ] `processing/spark_streaming/` (whole folder): the 5 old jobs, `reference_data.py`, `compact_silver.py`
  (ported to `marineflow/maintenance/`), `diagnose_bronze.py` (decide: port to `marineflow/maintenance/` or drop),
  `requirements.txt` (move to `processing/requirements.txt` if the image still needs it).
- [ ] `processing/jars/spark-bigquery-with-dependencies_2.12-0.40.0.jar`: nothing writes to BigQuery from Spark
  any more. Check `processing/Dockerfile` and remove it there too.
- [ ] `scripts/jobs.sh` and the mirror guard in `scripts/streams.sh` that only exists to protect against it.
- [ ] `tests/helpers.py` (`ast` extraction of the old jobs) and every test that only checks old code:
  `tests/test_jobs_script.py`, old-path parts of `tests/test_ais_sentinels.py`, `tests/test_compaction.py`,
  `tests/test_reference_mappings.py`.
- [ ] Old smoke tests: `tests/smoke/hot_alerts_smoke.py`, `silver_transform_smoke.py`, `compaction_smoke.py` (keep
  only the new-package equivalents).
- [ ] Parity/equality tests that compare the new package with the old jobs: once the old code is gone, they become
  plain behaviour tests or are dropped.

## Runtime
- [ ] `docker-compose.yml`: the five old Spark services (`spark-bronze`, `spark-bronze-metadata`,
  `spark-silver-positions`, `spark-silver-metadata`, `spark-hot-alerts`), their `sleep infinity` entrypoints, and
  the old hot-alerts checkpoint volume (v1).
- [ ] `docker-compose.yml`: the `streams` profile (the new services become the default layout).
- [ ] `.env.example`: variables nothing reads any more (`BQ_DATASET_SILVER`, and any old-only ones). Tell the
  owner about the stale `.env` entries (`BRONZE_MAX_FILES_PER_TRIGGER`, `BQ_DATASET_BRONZE`,
  `SPARK_EXECUTOR_MEMORY`, `SPARK_TRIGGER_INTERVAL`, `MESSAGE_SOURCE`); never edit `.env`.
- [ ] Prometheus: the four `spark-*` targets. Grafana generator: the `spark-.*` half of the job regex and anything
  that exists only for the old layout. Regenerate the JSON.

## Data and cloud (each step announced to the owner before running)
- [ ] GCS: old checkpoints `checkpoints/silver_positions_kafka`, `checkpoints/silver_metadata_kafka` (replaced by
  `*_v2`). Older leftovers if present: `checkpoints/bronze_positions`, `checkpoints/silver_positions`,
  `checkpoints/silver_metadata`, `pubsub-landing/`.
- [ ] GCS / BigQuery: every test dataset and test path used for the small-dataset validation:
  `gs://marineflow-lake-marineflow-489815/test_redesign/`, datasets `test_marineflow_bronze`,
  `test_marineflow_silver`, `test_marineflow_intermediate`, `test_marineflow_gold`, `test_marineflow_dq`, the
  BigLake connection `US.test-marineflow-lake` and its `roles/storage.objectViewer` binding on the lake bucket.
- [ ] The old `compact_silver.py` path in the owner's command sheet (replaced by `run.py maintain`).
- [ ] Silver Parquet written with the old schema (replaced by the backfill from Bronze).
- [ ] Docker: the v1 hot-alerts checkpoint volume, and images no service uses.
- [ ] BigQuery: `*__dbt_tmp*` tables that dbt unit tests leave in `marineflow_gold` / `marineflow_silver` (they
  expire after 12 h; confirm none remain). From now on unit tests run against the test datasets only.
- [ ] dbt version: local venv runs dbt 1.12.5 while CI pins dbt-bigquery 1.8.2; align them to one version.

## dbt
- [ ] `models/gold/` (moved to `marts/`): no leftovers of the old folder or its config keys in `dbt_project.yml`.
- [ ] Old names in SQL, tests and docs: `speed_change_rate`, `GPS_SPOOFING`, `nearest_port`, any `eez_*`.

## Documentation (rewritten, not patched)
- [ ] `README.md`, `CONTRIBUTING.md`, `FRESH_START.md`, `scripts/README.md`, `CLAUDE.md`: no mention of
  `spark_streaming`, `jobs.sh`, `docker exec ... spark-submit`, the old containers, "no target for hot alerts",
  "Spark jobs up / 4", or the `ast` helpers.
- [ ] `docs/img/architecture.svg` and `site/assets/img/architecture.svg` (copies), plus `site/index.html` and the
  counts in `tests/test_readme.py` / `tests/test_site.py`.
- [ ] `docs/plans/at-least-once-duplicates.md`: closed or rewritten to show what is left after staging dedupe.
- [ ] The design doc: drop the fallback and switch-over sections or mark them historical; delete this checklist.
- [ ] The owner's `COMANDOS VARIOS.txt`: list the old commands it still has and hand the list over; never edit
  it without asking.
- [ ] `graphify update .` so the knowledge graph stops showing the old files.

## Final check
- [ ] `git grep -nE "spark_streaming|jobs\.sh|marineflow-spark-(bronze|silver|hot)|speed_change_rate|GPS_SPOOFING|spark-bigquery|BQ_DATASET_SILVER|nearest_port"` returns nothing (or only intentional history in the design doc).
- [ ] All checks in CONTRIBUTING.md pass.
