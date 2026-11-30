# Working on MarineFlow

How changes are made here, and how the documentation is kept true. Short on purpose: the reasons are in the [README](README.md).

## The routine

1. **One branch per change** (`feat/...`, `fix/...`, `docs/...`), cut from an up-to-date `main`.
2. **Validate before merging.** Run the checks below. Say plainly what could not be verified (for example anything that needs the real GCP project).
3. **Merge with `--no-ff` into `main`, then delete the branch.** `main` is always green: CI runs on every push (`ci.yml`), and a push to `main` that touches `site/` is published by `pages.yml`.
4. **Ask before anything destructive or costly.** `docker compose down -v`, deleting Kafka topics or volumes, `gcloud storage rm`, `terraform apply`, any dbt command on `--target prod`, `--full-refresh`, `run.py init` / `backfill` / `maintain` against the real bucket. Experiments and dbt unit tests run on `--target dev` or `test`. GCS and BigQuery are a real project. [FRESH_START.md](FRESH_START.md) is a runbook to read, not a script to paste blindly.
5. **Never commit secrets** and do not read `.env`, `terraform.tfvars` or the credentials file in tooling. `.env.example` documents every variable.

## The checks

```bash
python -m pytest -q                                           # needs Java 17 for the tests marked spark
python -m pytest -q -m "not spark"                            # without Java: skips the local-SparkSession tests
vermin -t=3.8- --no-tips --violations processing/marineflow   # the Spark image runs Python 3.8
python -m compileall -q processing ingestion orchestration monitoring site tests
(cd transformation/dbt && ../../venv/bin/dbt parse --profiles-dir .)
python3 monitoring/grafana/generate_dashboards.py --check
docker compose config -q
(cd infra/terraform && terraform validate)
node --check site/tools/capture_shots.mjs
```

On macOS with Homebrew's OpenJDK: `JAVA_HOME=/opt/homebrew/opt/openjdk@17 PATH=/opt/homebrew/opt/openjdk@17/bin:$PATH venv/bin/python -m pytest -q`.

When the change touches them, also:

- **dbt models:** `dbt build --select <model>+ --target dev --profiles-dir .`, twice (a full build, then an incremental one:
  a `--full-refresh` never runs the `is_incremental()` branch). `dev` writes only the `dev_` datasets but scans the real
  Silver tables. Unit tests: `dbt test --select test_type:unit --target dev`. Never `--target prod` from a laptop.
- **The processing package, the image or Compose:** the smoke test on real Spark in the project image (backfill,
  `maintain --once`, hot path):

  ```bash
  docker run --rm --entrypoint /bin/sh -e PYTHONPATH=/opt/spark/processing \
    -v "$PWD/processing:/opt/spark/processing:ro" -v "$PWD/tests/smoke:/smoke:ro" \
    marineflow-spark:3.5.0 -c "python3 /smoke/marineflow_package_smoke.py"
  ```

CI (`.github/workflows/ci.yml`) runs vermin, compileall, the full pytest with Java 17, and `dbt parse` with
the dbt of `requirements-dbt.txt` (dbt-core 1.12.7, dbt-bigquery 1.12.4), the same the Airflow image runs. Nothing in CI
has GCP credentials. Locally: `venv/bin/pip install -r requirements-dev.txt -r requirements-dbt.txt` (one command, so the
numpy/pandas pins of the Spark tests hold).

## Documentation standards

- **English** for everything in the repository: code, comments, logs, READMEs.
- **The code is the source of truth.** A document that disagrees with the code is the bug. Re-read a module's header and docstrings when you edit it.
- **Numbers are tested, not typed.** The unit-test count, services, topics, gold models, DAG tasks, dbt tests and reference-table sizes appear in the README, the architecture diagram and the site; `tests/test_readme.py` and `tests/test_site.py` recompute them. Adding a test means updating those counts (the failing test prints the new number).
- **Generated files are never edited by hand:** the Grafana JSON (`monitoring/grafana/generate_dashboards.py`), the site's data (`site/tools/refresh_data.py`) and its screenshots (`site/tools/capture_shots.mjs`). Change the generator, rerun it, commit both.
- **Say what a thing measures, and what it does not.** Name a tile after the number it shows, not the cause you suspect. State limits in the README's *Known limitations* and what is verified in *What is verified, and what is not*.
- **Vessels stay anonymous in anything public:** no names, MMSI masked (first six digits), the MMSI column blurred in screenshots.
- **An open problem gets a written plan** in `docs/plans/` with its evidence, cause, ordered steps and acceptance check, and a line in *Known limitations*.
- **A problem found by testing goes in the README's engineering log** with how it was found and how it was fixed.
- **One README per area that has commands** (`scripts/`, `processing/marineflow/`, `transformation/dbt/`, `site/assets/shots/`); the top-level README links to them from *Where to read what*.

## Where a change goes

- **Spark processing** (Bronze, Silver, hot path, lake I/O, maintenance, a new stream):
  [processing/marineflow/README.md](processing/marineflow/README.md), "Where a change goes". Code stays Python 3.8,
  transforms have no I/O, only `config.py` reads the environment. A stream whose source or state changes gets a
  **new checkpoint path**. A new stream also needs a Compose service (the `x-stream` anchor), an entry in
  `scripts/streams.sh` and a Prometheus target. Nothing may write non-Delta files into `bronze/` or `silver/`.
- **A detection threshold:** `processing/marineflow/reference/detection.py` and the var in
  `transformation/dbt/dbt_project.yml`, together (a test keeps them equal).
- **dbt models, tests, data-quality checks:** [transformation/dbt/README.md](transformation/dbt/README.md). A new mart
  needs a contract in `models/marts/schema.yml`, unit tests, and a DAG task (a test fails if the DAG does not run
  every model). Incremental cutoffs use `incremental_cutoff_date()`.
- **A Silver column:** the Silver transform, then `models/staging/sources.yml` and the staging model. BigQuery reads
  the schema from the Delta log, so Terraform does not change; `tests/test_schema_alignment.py` checks the dbt side.
- **Running and stopping streams:** [scripts/README.md](scripts/README.md).
- **Infrastructure:** `infra/terraform/`. `terraform apply` is the owner's; on an empty lake `run.py init` comes first.
- **A dashboard panel:** edit `monitoring/grafana/generate_dashboards.py`, rerun it, commit the JSON. Guard every
  division (`(x > 0)`), exclude Kafka's internal topics, avoid anything with its own scrollbar.
- **Wiping and relaunching:** [FRESH_START.md](FRESH_START.md). Open problems: `docs/plans/`.
