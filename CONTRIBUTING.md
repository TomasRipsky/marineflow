# Working on MarineFlow

How changes are made here, and how the documentation is kept true. Short on purpose: the reasons are in the [README](README.md).

## The routine

1. **One branch per change** (`feat/...`, `fix/...`, `docs/...`), cut from an up-to-date `main`.
2. **Validate before merging.** Run the checks below. Say plainly what could not be verified (for example anything that needs the real GCP project).
3. **Merge with `--no-ff` into `main`, then delete the branch.** `main` is always green: CI runs on every push (`ci.yml`), and a push to `main` that touches `site/` is published by `pages.yml`.
4. **Ask before anything destructive or costly.** `docker compose down -v`, deleting Kafka topics or volumes, `gcloud storage rm`, `terraform apply`, any dbt command on `--target prod`, `--full-refresh`, `run.py init` / `backfill` / `maintain` against the real bucket. Experiments and dbt unit tests run on `--target dev` or `test`. GCS and BigQuery are a real project. [FRESH_START.md](FRESH_START.md) is a runbook to read, not a script to paste blindly.
5. **Never commit secrets** and do not read `.env`, `terraform.tfvars` or the credentials file in tooling. `.env.example` documents every variable.

## Git and rollback

- **History is never rewritten on `main`:** no force push, no `reset` of `main`, no deleting `main` or tags. A bad merge is
  undone with `git revert -m 1 <merge>` (a new commit), so every earlier state stays reachable.
- **Every merge into `main` is one `--no-ff` merge commit** whose message says what changed and why (measured numbers
  when there are any); the commit is the unit of rollback.
- **Stable points are annotated tags** `stable/YYYY-MM-DD-<what>`, created on `main` after CI and Pages are green and,
  for data changes, after the production rebuild was verified. Roll back to one with
  `git switch -c rollback/<date> stable/<tag>` (inspect), then `git revert` the merges after it on `main`.
- Note that a code rollback does not roll back BigQuery: after reverting a dbt model, rebuild it (full refresh, then
  incremental) on `prod`.
