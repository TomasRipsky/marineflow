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

## 1. Risk score saturates at 100 - done (2026-11-30)

Speed anomalies now score per episode: `vessel_speed_anomalies` keeps one row per step and adds `episode_id` /
`episode_start` (gaps and islands; a normal measurable step, another type or a silence over
`speed_episode_break_minutes` ends an episode), and `vessel_risk_score` counts episodes. Episodes live in the per-step
mart rather than a new mart: the windows already run there over every step (normal steps are what break an episode),
and no new table, DAG task or test wiring was needed. Speed limits moved to the var `vessel_type_speed_limits`
(calibrated on 2026-10-02 steps; special_craft 20 -> 40 kn, passenger 30 -> 40 kn). Production 2026-10-02 before/after:
vessels at 100: 21 -> 0; max points 315 -> 87; top 8 all 100 -> 87, 86, 80, 65, 60, 51, 50, 49; OVER_TYPE_LIMIT rows
1,635 -> 249 (93 episodes). `least(risk_points, 100)` is kept; re-check it after the multi-day run (item 3), where 30
days of events could saturate again (then a bounded transform such as `100 * (1 - exp(-points / k))`).

## 2. Hot-path alerts are noisy (live run 2026-11-30: 148 SUDDEN_SPEED_CHANGE vs 5 others in 15 min)

**Done 2026-12-07.** Cause: the track confirmation compared calculated speeds over intervals as
short as 30 s, where 100-200 m of GPS noise moves the calculated speed by 6-13 kn, so a SOG glitch plus noise passed.
Fix in `transforms/hot/alerts.py`: a confirmed change is a candidate held in state and raised only if the next measured
interval holds it (SOG within 10 kn of the new value, calculated speed still 10 kn from the speed before); a position
jump drops it. Every speed alert type is rate-limited per vessel by `HOT_ALERT_COOLDOWN_MINUTES` (60, ping time). The
state gained four fields, so the checkpoint moved to `hot_alerts_v3` (volume `hot-alerts-checkpoint-v3`; the v2
volume is in `legacy-cleanup.md`). Verified: unit tests (noise, hold, jump, cooldown), the smoke test in the image.
Live run 2026-12-07 13:23-13:51 UTC (83,401 positions in `vessel-positions-bronze`), replayed offline through the
old and the new `process_vessel` (one ping per call): SUDDEN_SPEED_CHANGE 110 -> 48 (-56%), OVER_SPEED_LIMIT 6 -> 4,
SPEED_MISMATCH 2 -> 2. The 48 left are 48 different vessels and mostly real (calculated speed agrees with the new SOG:
fast craft at 25-33 kn, stops from 18-28 kn). The live topic itself is not a fair count: with a new checkpoint and
`KAFKA_STARTING_OFFSETS=earliest` the v3 stream replayed the topic's whole retention first (222 SUDDEN_SPEED_CHANGE
in 28 min, one per vessel, most from older data). Any future checkpoint change of `hot_alerts` does the same; set
`KAFKA_STARTING_OFFSETS=latest` for that first start if a replay of old alerts is unwanted.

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

**Done in dbt (branch, measured on dev 2026-12-07):** seed `world_port_index` (NGA WPI, 3,669 ports) and
`int_position_ports` (nearest port within `port_radius_km` = 5 km, grid pre-join); `int_position_steps` and
`int_vessel_last_ping_daily` take their port columns from it, so every mart uses the catalogue. Silver's boxes are
kept (Spark unchanged). 2026-10-02 on dev vs prod: erratic course 148 -> 60 vessel-days, port traffic 11 -> 861
ports, loitering 220 -> 159 sessions, positions in port 221,565 -> 595,858 of 1,261,841. Prod rollout needs the
owner: `--full-refresh` of the intermediate models and the marts that read ports (port_traffic changes grain to
port_id). STS still not re-added: it needs its own design. Original note:

Only 15 port boxes (`processing/marineflow/reference/geography.py`). Effects measured: `vessel_erratic_course` still
flags ferries in archipelagos and straits (148 vessel-days on 2026-10-02, mostly passenger/high-speed craft), port
traffic and `port_name` are limited. Plan: World Port Index as a dbt seed + BigQuery geo join (ST_DWITHIN) in an
intermediate model; keep Silver's port boxes or move port enrichment to dbt entirely (then Silver keeps lat/lon only).
Do not re-add the STS flag without it (see CLAUDE.md).

## 5. Smaller items

- ~~AIS Class B, message time in Silver metadata, latency on backfilled days~~ done on branch
  `worktree-agent-a587e0546e5fdbf1e` (2026-12-07), not yet deployed. Producer subscribes to and routes
  `StandardClassBPositionReport`, `ExtendedClassBPositionReport` and `StaticDataReport`; Bronze records `MessageType`
  (and `PartNumber`, `time_utc` for metadata); Silver metadata carries `event_timestamp` and `message_type`;
  `stg_vessel_metadata` ranks by message time and takes name / call sign / type as the latest non-null value, so a
  Class B vessel's part A (name) and part B (type) combine. `dq_daily_metrics.latency_*` is now Bronze
  `ingestion_timestamp - time_utc` for rows ingested within `latency_max_lag_hours` (24 h): on dev, 2026-10-02 p50
  78 s / p99 4,060 s (was ~58 days). Deployment: stop every writer, `run.py init` (adds the new columns with
  ALTER TABLE ADD COLUMNS; the streams append without schema evolution and would fail on the new columns
  otherwise), restart, restart the producer. To measure: `pct_unknown_type` (16.6-18.7% on dev before Class B)
  after a day of Class B static data. aisstream.io announces its shutdown on 2026-12-31.
- Bronze keeps the 999 replayed rows of 2026-10-02 on purpose (raw archive; staging deduplicates). Remove only if the
  owner prefers a clean Bronze.
- Owner side: the stale `.env` variables listed in `docs/plans/legacy-cleanup.md` (never edited by Claude).

## Diagnosed 2026-12-07: Bronze vs Silver row differences are double receptions, not loss

Silver had 3 rows fewer than Bronze on 2026-11-30 and 1 fewer on 2026-12-07. Per-MMSI counts locate them: one row each
for 367375270, 367389230, 367479990 (11-30) and 367669370 (12-07). Each is the same AIS report heard twice, by two
receivers, 0.7 ms apart (e.g. 13:36:03.167205 and 13:36:03.167905, same position to 1e-6 deg). Silver timestamps
carry milliseconds and `deduplicate()` keeps one row per `(mmsi, event_timestamp)`, so it merges them, as intended.
`dq_daily_metrics.bronze_silver_diff_pct` (0.002% on 11-30) counts them; no fix needed.

## Backlog: replace aisstream.io before it shuts down (2026-12-31 UTC)

aisstream.io's documentation announces its shutdown on 2026-12-31 (UTC). Candidate: Open Waters
(https://openwaters.io/ais/), read from the vendor's pages on 2026-12-07, not yet tested:
- `wss://ais.openwaters.io/v0/stream` is documented as aisstream-compatible (same `subscribe` message and
  `Message`/`MessageType`/`MetaData` frames); the producer change would be `AIS_WS_URL` + key + bounding box.
- Free personal token: 2 streams, 50 msg/s, at most ~400 sq deg (about 20x20 deg). Today we subscribe
  globally at ~95 msg/s, so the project would move to one region; Nordic waters (Kystverket, Digitraffic
  direct) are its strongest coverage. World-wide is the paid World plan.
- Licensing: keep each record's `source`, credit every source; aggregated stats are fine, raw positions or
  tracks must not be redistributed; ODbL share-alike may apply to a published derived database (check
  `site/assets/data.js`); ask hello@openwaters.io whether a public portfolio counts as personal use.
- First step: a 10-minute spike on the anonymous `v1` stream over a Baltic box (msg/s, message types), then
  the owner creates a free token for `v0`.
