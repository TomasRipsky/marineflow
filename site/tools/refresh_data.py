"""Refresh site/assets/data.js from the real BigQuery tables (read-only queries).

    python3 site/tools/refresh_data.py            # needs the `bq` CLI and gcloud credentials
    python3 site/tools/refresh_data.py --project my-project --date 2026-10-02

Two snapshots are written, and the page switches between them: the latest data day ("day", by default the newest
Silver day) and every run so far ("all", from the first to the last Silver day). Within a snapshot every query
filters on the same days, so the counts agree with each other.

Every number on the site's "results" sections comes from here, so each one can be traced to a query below.
Vessels are shown without names and with the MMSI masked (first six digits only): the site shows what the
pipeline found, not a list of ships to look up, and a risk score is a pipeline output, not an accusation.
"""
import argparse
import datetime
import json
import pathlib
import subprocess
import sys

OUT = pathlib.Path(__file__).resolve().parents[1] / "assets" / "data.js"


def make_runner(project):
    def run(sql):
        cmd = ["bq", f"--project_id={project}", "query", "--use_legacy_sql=false", "--format=json", "--max_rows=5000", sql]
        result = subprocess.run(cmd, capture_output=True, text=True)
        if result.returncode != 0:
            sys.exit(f"bq failed:\n{result.stderr}\nSQL: {sql}")
        return json.loads(result.stdout or "[]")
    return run


def num(rows, *keys):
    """bq returns every value as a string; convert the numeric ones."""
    out = []
    for row in rows:
        item = dict(row)
        for key in keys:
            if item.get(key) is not None:
                item[key] = float(item[key]) if "." in item[key] else int(item[key])
        out.append(item)
    return out


def mask(mmsi):
    return str(mmsi)[:6] + "***"


def snapshot(run, project, lo, hi):
    """Every number of the results sections for the data days lo..hi (one day, or every run)."""
    table = f"`{project}.marineflow_silver.vessel_positions_clean`"
    gold = f"`{project}.marineflow_gold"
    between = f"BETWEEN DATE '{lo}' AND DATE '{hi}'"
    # the subquery keeps the partition filter on every Silver query below
    silver = f"(SELECT * FROM {table} WHERE partition_date {between})"
    bucket = 300 if lo == hi else 3600                     # five-minute bars for a day, hourly bars across runs
    d = {"from": lo, "to": hi, "bucket_seconds": bucket}

    d["silver"] = num(run(f"""
        SELECT COUNT(*) positions, COUNT(DISTINCT mmsi) vessels, COUNT(DISTINCT flag_country) flags,
               COUNT(DISTINCT partition_date) days, COUNT(DISTINCT TIMESTAMP_TRUNC(event_timestamp, HOUR)) hours,
               CAST(MIN(event_timestamp) AS STRING) first_ts, CAST(MAX(event_timestamp) AS STRING) last_ts
        FROM {silver}"""), "positions", "vessels", "flags", "days", "hours")[0]

    d["gold"] = num(run(f"""
        SELECT COUNT(*) vessel_days, ROUND(SUM(estimated_distance_km)) km, SUM(sharp_turns) sharp_turns,
               SUM(sudden_speed_changes) sudden_changes
        FROM {gold}.vessel_activity_summary` WHERE date_day {between}"""), "vessel_days", "km", "sharp_turns", "sudden_changes")[0]

    d["rows"] = {row["t"]: int(row["n"]) for row in run(f"""
        SELECT 'port_traffic' t, COUNT(*) n FROM {gold}.port_traffic` WHERE date_day {between} UNION ALL
        SELECT 'vessel_activity_summary', COUNT(*) FROM {gold}.vessel_activity_summary` WHERE date_day {between} UNION ALL
        SELECT 'vessel_dark_events', COUNT(*) FROM {gold}.vessel_dark_events` WHERE event_date {between} UNION ALL
        SELECT 'vessel_erratic_course', COUNT(*) FROM {gold}.vessel_erratic_course` WHERE date_day {between} UNION ALL
        SELECT 'vessel_loitering', COUNT(*) FROM {gold}.vessel_loitering` WHERE event_date {between} UNION ALL
        SELECT 'vessel_risk_score', COUNT(*) FROM {gold}.vessel_risk_score` WHERE score_date {between} UNION ALL
        SELECT 'vessel_speed_anomalies', COUNT(*) FROM {gold}.vessel_speed_anomalies` WHERE event_date {between}""")}

    # data quality, as dq_daily_metrics measured it, summed over the days
    d["dq"] = num(run(f"""
        SELECT SUM(bronze_rows) bronze_rows, SUM(silver_rows) silver_rows, SUM(duplicates_removed) duplicates_removed,
               SUM(rejected_positions) rejected_positions
        FROM {gold}.dq_daily_metrics` WHERE metric_date {between}"""),
        "bronze_rows", "silver_rows", "duplicates_removed", "rejected_positions")[0]

    d["flags"] = num(run(f"""
        SELECT flag_country k, COUNT(DISTINCT mmsi) n FROM {silver}
        WHERE flag_country IS NOT NULL GROUP BY 1 ORDER BY 2 DESC LIMIT 10"""), "n")
    d["regions"] = num(run(f"SELECT ocean_region k, COUNT(*) n FROM {silver} GROUP BY 1 ORDER BY 2 DESC"), "n")
    # one type per vessel: its latest vessel-day in the range (for one day, every vessel-day)
    latest_type = f"""(SELECT mmsi, vessel_type FROM {gold}.vessel_activity_summary` WHERE date_day {between}
                      QUALIFY ROW_NUMBER() OVER (PARTITION BY mmsi ORDER BY date_day DESC) = 1)"""
    d["types"] = num(run(f"SELECT vessel_type k, COUNT(*) n FROM {latest_type} GROUP BY 1 ORDER BY 2 DESC LIMIT 8"), "n")
    # Why a vessel has no type: it never sent a static message in the window, or only declared AIS type 0.
    d["unknown_types"] = num(run(f"""
        WITH v AS (SELECT mmsi FROM {latest_type} WHERE vessel_type = 'unknown'),
             m AS (SELECT mmsi, COUNTIF(vessel_type_normalized != 'unknown') AS known
                   FROM `{project}.marineflow_silver.vessel_metadata` GROUP BY mmsi)
        SELECT COUNTIF(m.mmsi IS NULL) AS no_static, COUNTIF(m.known = 0) AS type_zero
        FROM v LEFT JOIN m USING (mmsi)"""), "no_static", "type_zero")[0]
    d["minutes"] = num(run(f"""
        SELECT FORMAT_TIMESTAMP('%Y-%m-%d %H:%M', TIMESTAMP_SECONDS({bucket} * DIV(UNIX_SECONDS(event_timestamp), {bucket}))) t,
               COUNT(*) n
        FROM {silver} GROUP BY 1 ORDER BY 1"""), "n")
    d["grid"] = [[int(r["la"]), int(r["lo"]), int(r["n"])] for r in run(f"""
        SELECT CAST(ROUND(latitude / 2) * 2 AS INT64) la, CAST(ROUND(longitude / 2) * 2 AS INT64) lo, COUNT(*) n
        FROM {silver} WHERE latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180 GROUP BY 1, 2""")]

    # vessels per port: distinct vessels for one day, vessel-days summed across runs
    d["ports"] = num(run(f"""
        SELECT port_name, port_country, SUM(unique_vessels) unique_vessels, SUM(total_position_reports) total_position_reports,
               SUM(cargo_vessels) cargo_vessels, SUM(tanker_vessels) tanker_vessels, SUM(passenger_vessels) passenger_vessels,
               ROUND(SAFE_DIVIDE(SUM(avg_speed_in_port * total_position_reports), SUM(total_position_reports)), 1) avg_speed
        FROM {gold}.port_traffic` WHERE date_day {between}
        GROUP BY 1, 2 ORDER BY total_position_reports DESC LIMIT 8"""),
        "unique_vessels", "total_position_reports", "cargo_vessels", "tanker_vessels", "passenger_vessels", "avg_speed")

    # each vessel's highest score in the range (one row per vessel and data day in the table)
    scores = f"""(SELECT * FROM {gold}.vessel_risk_score` WHERE score_date {between}
                 QUALIFY ROW_NUMBER() OVER (PARTITION BY mmsi ORDER BY risk_points DESC, score_date DESC) = 1)"""
    top = num(run(f"""
        SELECT mmsi, flag_country, vessel_type_normalized t, dark_events_30d dark, speed_anomalies_30d speed,
               speed_mismatches_30d mismatch, loiter_events_30d loiter, risk_points points, risk_score
        FROM {scores} ORDER BY risk_points DESC, mmsi LIMIT 8"""),
        "dark", "speed", "mismatch", "loiter", "points", "risk_score")
    for row in top:
        row["mmsi"] = mask(row["mmsi"])
    d["top_risk"] = top
    d["risk_distribution"] = num(run(f"SELECT risk_score k, COUNT(*) n FROM {scores} GROUP BY 1 ORDER BY 1"), "k", "n")

    anomalies = f"(SELECT * FROM {gold}.vessel_speed_anomalies` WHERE event_date {between})"
    d["anomaly_buckets"] = num(run(f"SELECT anomaly_type k, COUNT(*) n FROM {anomalies} GROUP BY 1 ORDER BY 2 DESC"), "n")
    d["anomaly_total"] = int(run(f"SELECT COUNT(*) n FROM {anomalies}")[0]["n"])

    # The case file: the fastest position jump (bad data, kept out of the risk score) and its two positions.
    worst = run(f"""
        SELECT mmsi, CAST(event_timestamp AS STRING) ts, calculated_speed_knots, seconds_since_prev
        FROM {anomalies} WHERE anomaly_type = 'POSITION_JUMP' ORDER BY calculated_speed_knots DESC LIMIT 1""")
    d["case"] = {}
    if worst:
        worst = worst[0]
        pair = run(f"""
            SELECT CAST(event_timestamp AS STRING) ts, latitude, longitude, speed_over_ground sog, navigational_status status
            FROM {silver} WHERE mmsi = '{worst['mmsi']}'
              AND event_timestamp BETWEEN TIMESTAMP_SUB(TIMESTAMP '{worst['ts']}', INTERVAL {int(float(worst['seconds_since_prev'])) + 1} SECOND) AND TIMESTAMP '{worst['ts']}'
            ORDER BY event_timestamp DESC LIMIT 2""")
        d["case"] = {"mmsi": mask(worst["mmsi"]), "speed_knots": round(float(worst["calculated_speed_knots"])),
                     "positions": [{"ts": p["ts"], "lat": round(float(p["latitude"]), 3), "lon": round(float(p["longitude"]), 3),
                                    "sog": float(p["sog"]) if p["sog"] is not None else None, "status": p["status"]}
                                   for p in reversed(pair)]}
    return d


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", default="marineflow-489815")
    parser.add_argument("--date", help="data day of the 'latest day' view (YYYY-MM-DD); default: the newest Silver day")
    args = parser.parse_args()
    run = make_runner(args.project)
    table = f"`{args.project}.marineflow_silver.vessel_positions_clean`"
    span = run(f"""SELECT CAST(MIN(partition_date) AS STRING) lo, CAST(MAX(partition_date) AS STRING) hi
                   FROM {table} WHERE partition_date >= DATE '1970-01-01'""")[0]
    day = args.date or span["hi"]
    for value in (day, span["lo"], span["hi"]):
        datetime.date.fromisoformat(value)               # refuse anything that is not a date before it reaches SQL

    data = {"generated_at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"), "day": day,
            "scopes": {"day": snapshot(run, args.project, day, day),
                       "all": snapshot(run, args.project, span["lo"], span["hi"])}}

    OUT.write_text("// Generated by site/tools/refresh_data.py from the real BigQuery tables. Do not edit by hand.\n"
                   "window.MARINEFLOW = " + json.dumps(data, indent=1, ensure_ascii=False) + ";\n")
    print(f"wrote {OUT} ({OUT.stat().st_size} bytes): day {day} {data['scopes']['day']['silver']['positions']} positions, "
          f"all runs {data['scopes']['all']['silver']['positions']}")


if __name__ == "__main__":
    main()
