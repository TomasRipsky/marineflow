# Next steps (handoff of 2026-11-30)

State at handoff: `main` at the merge of `fix/latest_known_vessel_type`, pushed; CI and Pages green; the site shows the
rebuilt 2026-10-02 day. Everything below was measured on production data unless it says otherwise. Read `CLAUDE.md`
first (safety rules, gotchas), then the item you pick. Each item says where the code is and how to prove the fix.

## Working rules that matter for every item

- Experiments and dbt unit tests: `--target dev` (datasets `dev_marineflow_*`, 1-day table expiry). Production
  (`--target prod`) only once a change is proven; after a model change run a **full refresh and an incremental build**
  (a full refresh does not execute `is_incremental()` blocks).
- dbt is 1.12.7 / dbt-bigquery 1.12.4 everywhere (`requirements-dbt.txt`, CI, Airflow image). Local env:
  `venv/bin/pip install -r requirements-dev.txt -r requirements-dbt.txt` (one command).
- Live runs: the owner asked never to leave the producer on overnight. Arm a stop before starting, as one script
  whose PID you keep, and cancel it by killing that script (killing only its `sleep` runs the rest at once):
  `nohup sh -c "sleep 1800; kill $(cat producer.pid); scripts/streams.sh stop; docker compose stop" & echo $! > autostop.pid`
- The site: `venv/bin/python site/tools/refresh_data.py` (read-only BigQuery), `node site/tools/capture_shots.mjs`
  (stack running with data). Counts in README/site/diagrams are tested (`tests/test_readme.py`, `tests/test_site.py`).

## 1. Risk score saturates at 100 (highest value: it is what the site shows first)

**Measured (score_date 2026-10-02):** 21 vessels at the cap, up to 315 points; the 8 leaders on the site are all 100.
The capped vessels are special_craft (14), passenger (4), tug (2), fishing (1), with on average 23-40
`OVER_TYPE_LIMIT` rows each, 0-3 sudden speed changes and no AIS gaps. Points barely depend on how much a vessel
transmits (corr(points, pings) = 0.2). Two causes:

1. **Events are counted per step, not per episode.** `vessel_speed_anomalies` has one row per step between pings, so a
   20-minute fast run with 30 s pings is ~40 rows x 5 points. Fix: collapse consecutive anomalous steps of the same
   type and vessel into one episode (gaps-and-islands over `int_position_steps`, break on a normal step or a silence of
   `loiter_session_break_minutes`-like var), score episodes. Either a new mart `vessel_speed_episodes` that the risk
   score reads, or episodes computed inside `vessel_risk_score`; keep the per-step table (useful for analysis).
2. **Type limits too low for some categories** (`type_limits` CTE in `models/marts/vessel_speed_anomalies.sql`):
   `special_craft` = 20 kn but AIS 50-59 includes pilot, SAR and law-enforcement boats that routinely exceed it;
   `passenger` = 30 kn includes fast ferries. Fix: move the limits to a dbt seed or vars (one place, documented
   source), raise those two or split `special_craft` by AIS code (pilot 50, SAR 51, law enforcement 55 vs the rest).
   Keep `tests/test_reference_mappings.py` (every category has a limit) passing.

Then reconsider the cap: with episodes, `least(points, 100)` may stop saturating; if not, a bounded transform
(e.g. `100 * (1 - exp(-points / k))`) ranks vessels instead of tying them. Weights are vars (`risk_weights`).
**Prove it:** unit test with one long fast run = one episode; distribution of `risk_score` on 2026-10-02 before/after
(how many at 100, top-8 spread); update the site (risk table and note) and README.

## 2. Hot-path alerts are noisy (live run 2026-11-30: 148 SUDDEN_SPEED_CHANGE vs 5 others in 15 min)

Code: `processing/marineflow/transforms/hot/alerts.py`, thresholds in `processing/marineflow/reference/detection.py`
(the shared block must stay equal to the dbt vars; a test enforces it). The hot path compares each ping with one
reference ping and uses a single 35 kn limit (no vessel type in the stream). Ideas, in order: require the speed change
to persist over two measured intervals; rate-limit one alert type per vessel per N minutes (state already per vessel);
compare against the gold `SOG_GLITCH` rate. **Prove it:** unit tests in `tests/processing/test_hot_alerts.py`, the
smoke test in the image, then a 20-30 min live run (with the stop armed) and the alerts-by-type panel.

## 3. A multi-day run (needed to validate several things at once)

Never run yet: the 30-day risk window, `vessel_erratic_course` over weeks, the daily VACUUM that actually deletes
files (168 h retention), Kafka retention across a stop, the `dq_unknown_type_coverage` warning shrinking as static
messages accumulate (today 22% of vessel-days are `unknown`: 4,489 never sent a static message in 4.5 h, 707 declared
AIS type 0). Needs the owner's go-ahead for cost and the machine being on; daytime windows with the stop armed are
fine. Check `dq_daily_metrics` per day and the DAG's hourly runs.

## 4. Real port catalogue (unblocks better loitering, port traffic, erratic course)

Only 15 port boxes (`processing/marineflow/reference/geography.py`). Effects measured: `vessel_erratic_course` still
flags ferries in archipelagos and straits (148 vessel-days on 2026-10-02, mostly passenger/high-speed craft), port
traffic and `port_name` are limited. Plan: World Port Index as a dbt seed + BigQuery geo join (ST_DWITHIN) in an
intermediate model; keep Silver's port boxes or move port enrichment to dbt entirely (then Silver keeps lat/lon only).
Do not re-add the STS flag without it (see CLAUDE.md).

## 5. Smaller items

- AIS Class B messages (only Class A `PositionReport`/`ShipStaticData` are ingested): producer subscription + Bronze
  extract for `StandardClassBPositionReport` / `StaticDataReport`.
- `dq_daily_metrics.latency_*` is meaningless for backfilled days (processing time is the backfill time); label it or
  compute latency from Bronze `ingestion_timestamp` for streamed rows only.
- Silver metadata has no message time (only `processing_timestamp`), so "latest static data" is arrival order: carry
  the AIS message time into Silver metadata if exact recency matters.
- Bronze keeps the 999 replayed rows of 2026-10-02 on purpose (raw archive; staging deduplicates). Remove only if the
  owner prefers a clean Bronze.
- Owner side: the stale `.env` variables listed in `docs/plans/legacy-cleanup.md` (never edited by Claude).
