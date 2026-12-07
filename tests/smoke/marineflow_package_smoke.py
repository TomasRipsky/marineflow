"""Smoke test of the new package (processing/marineflow) on real Spark, no Kafka, no GCP.

1. `run.py backfill silver_positions` through spark-submit, exactly as a container runs it, over a
   local Bronze Delta table written for the occasion (OUTPUT_ROOT/CHECKPOINT_ROOT point at a temp dir);
   the Silver Delta table is read back, the backfill is re-run (same row count), then
   `run.py maintain --once` runs one OPTIMIZE/VACUUM cycle over the lake. The Delta jars are the ones
   baked into the image. Then a Silver metadata table in the pre-message-time schema gets its new columns
   from `run.py init`, and a Class B StaticDataReport row appends to it.
2. The hot path (applyInPandasWithState with the real GroupState) over a synthetic `rate` stream:
   four vessels ping every 60 s of event time and move 0.67 nm per ping (40 kn, over the 35 kn
   limit and under the 60 kn jump threshold) while reporting SOG 10, and every fifth ping has SOG 102.3
   ("not available"). Expected: SPEED_MISMATCH (the SOG contradicts the track) and OVER_SPEED_LIMIT (no
   SOG to contradict it) only.

Run from the repo root inside the project's Spark image (Python 3.8, the pinned pandas/pyarrow):

    docker run --rm --entrypoint /bin/sh \
      -e PYTHONPATH=/opt/spark/processing \
      -v "$PWD/processing:/opt/spark/processing:ro" \
      -v "$PWD/tests/smoke:/smoke:ro" \
      marineflow-spark:3.5.0 \
      -c "python3 /smoke/marineflow_package_smoke.py"

or, without Docker, with Java, pyspark==3.5.0, delta-spark==3.2.0 and the Delta jars on Spark's classpath:
`python tests/smoke/marineflow_package_smoke.py`.
"""
import os
import subprocess
import sys
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

REPO_PROCESSING = Path(__file__).resolve().parent.parent.parent / "processing"
PROCESSING = Path(os.getenv("MARINEFLOW_PROCESSING", REPO_PROCESSING))
if not (PROCESSING / "marineflow").is_dir():
    PROCESSING = Path("/opt/spark/processing")
sys.path.insert(0, str(PROCESSING))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from marineflow import config  # noqa: E402
from marineflow.io import lake  # noqa: E402
from marineflow.spark import DELTA_CONF  # noqa: E402
from marineflow.transforms.silver import positions as silver_positions  # noqa: E402

RUN_SECONDS = 30


def fail(message):
    print("FAIL: " + message)
    sys.exit(1)


def spark_submit():
    import pyspark
    bundled = Path(pyspark.__file__).parent / "bin" / "spark-submit"
    return str(bundled) if bundled.exists() else "/opt/spark/bin/spark-submit"


def backfill_through_run_py(spark, root):
    env = dict(os.environ, OUTPUT_ROOT=str(root / "out"), CHECKPOINT_ROOT=str(root / "cp"),
               GCP_PROJECT_ID="smoke", PYTHONPATH=str(PROCESSING), SPARK_MASTER="local[1]",
               PYSPARK_PYTHON=sys.executable)
    cfg = config.load(env)
    t0 = datetime(2026, 11, 1, 10, 0, 0)
    rows = [{"MMSI": "224000001", "ShipName": "SHIP", "Latitude": 41.3, "Longitude": 2.1, "Sog": 10.0,
             "TrueHeading": h, "NavigationalStatus": 0, "time_utc": t0 + timedelta(minutes=i),
             "ingestion_timestamp": t0, "_batch_id": "b"} for i, h in enumerate((359, 1, 3))]
    bronze = spark.createDataFrame(rows, silver_positions.bronze_schema())
    lake.append(bronze.withColumn("partition_date", F.to_date("time_utc")), cfg.paths.bronze_positions,
                ["partition_date"], "smoke", 0)

    def run_py(*args):
        command = [spark_submit(), "--master", "local[1]", str(PROCESSING / "marineflow" / "run.py")] + list(args)
        result = subprocess.run(command, env=dict(env, STOP_MARKER_DIR=str(root / "run")), capture_output=True,
                                text=True)
        if result.returncode != 0:
            fail("run.py {} exited {}:\n{}".format(" ".join(args), result.returncode, result.stderr[-3000:]))

    run_py("backfill", "silver_positions", "--date", "2026-11-01")
    silver = lake.read(spark, cfg.paths.silver_positions).orderBy("event_timestamp").collect()
    changes = [r.heading_change_degrees for r in silver]
    if changes != [None, 2.0, 2.0]:
        fail("unexpected heading changes {}".format(changes))
    print("OK: run.py backfill wrote {} Silver rows to Delta, heading 359 -> 1 is 2 degrees".format(len(silver)))

    run_py("backfill", "silver_positions", "--date", "2026-11-01")
    if lake.read(spark, cfg.paths.silver_positions).count() != len(silver):
        fail("re-running the backfill changed the Silver row count")
    print("OK: re-running the backfill keeps {} rows".format(len(silver)))

    run_py("maintain", "--once")
    if not (root / "run" / "lake_maintenance.state").exists():
        fail("run.py maintain --once left no VACUUM state")
    print("OK: run.py maintain --once optimized and vacuumed the lake")

    # A Silver metadata table as written before the message time existed; `init` must add the new columns,
    # after which the stream's append (no schema evolution) of a Class B row succeeds.
    import json

    from marineflow.transforms.bronze import metadata as bronze_metadata
    from marineflow.transforms.silver import metadata as silver_metadata

    part_b = json.dumps({"MessageType": "StaticDataReport", "MetaData": {"MMSI": 338000001, "ShipName": "",
                         "time_utc": "2026-11-01T10:00:00+00:00"},
                         "Message": {"StaticDataReport": {"UserID": 338000001, "PartNumber": True,
                                     "ReportA": {"Name": ""}, "ReportB": {"ShipType": 37, "CallSign": "WDA1"}}}})
    landing = spark.createDataFrame([(part_b,)], "value string").select(
        F.from_json("value", bronze_metadata.landing_schema()).alias("d")).select("d.*")
    accepted, _ = bronze_metadata.to_bronze(landing, "b", "smoke")
    silver_row = silver_metadata.to_silver(accepted, "s")
    lake.append(silver_row.drop("event_timestamp", "message_type"), cfg.paths.silver_metadata,
                silver_metadata.PARTITION_COLS, "smoke-old", 0)
    run_py("init")
    lake.append(silver_row, cfg.paths.silver_metadata, silver_metadata.PARTITION_COLS, "smoke-new", 0)
    rows = lake.read(spark, cfg.paths.silver_metadata).orderBy("_silver_batch_id", "event_timestamp").collect()
    got = sorted(((r.vessel_type_normalized, r.callsign, r.message_type, r.event_timestamp is None) for r in rows),
                 key=lambda t: t[2] or "")
    if got != [("sailing_or_pleasure", "WDA1", None, True),
               ("sailing_or_pleasure", "WDA1", "StaticDataReport", False)]:
        fail("unexpected Silver metadata after init: {}".format(got))
    print("OK: run.py init added the new Silver metadata columns; a Class B part B row then appends")


def hot_path(spark):
    from pyspark.sql.streaming.state import GroupStateTimeout

    from marineflow.transforms.hot import alerts

    ping = F.floor(F.col("value") / 4)
    stream = (spark.readStream.format("rate").option("rowsPerSecond", 40).load().select(
        (F.lit(224000000) + F.col("value") % 4).cast("string").alias("MMSI"),
        (F.lit(10.0) + ping * (40.0 / 60 / 60)).alias("Latitude"),
        F.lit(10.0).alias("Longitude"),
        F.when(F.col("value") % 5 == 0, F.lit(102.3)).otherwise(F.lit(10.0)).alias("Sog"),
        F.date_format(F.timestamp_seconds(F.lit(1790000000) + ping * 60), "yyyy-MM-dd'T'HH:mm:ssXXX").alias("time_utc"),
    ))
    raised = stream.groupBy("MMSI").applyInPandasWithState(
        alerts.process_vessel, outputStructType=alerts.output_schema(), stateStructType=alerts.state_schema(),
        outputMode="append", timeoutConf=GroupStateTimeout.ProcessingTimeTimeout)
    query = (raised.writeStream.format("memory").queryName("alerts").outputMode("append")
             .trigger(processingTime="3 seconds").start())
    query.awaitTermination(RUN_SECONDS)
    error = query.exception()
    query.stop()
    if error is not None:
        fail("the hot path query crashed: {}".format(error))
    counts = {r["alert_type"]: r["n"] for r in
              spark.sql("SELECT alert_type, COUNT(*) AS n FROM alerts GROUP BY alert_type").collect()}
    if set(counts) != {"SPEED_MISMATCH", "OVER_SPEED_LIMIT"}:
        fail("expected only SPEED_MISMATCH and OVER_SPEED_LIMIT, got {}".format(counts))
    print("OK: hot path on real GroupState, alerts {}".format(counts))


def main():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ["PYTHONPATH"] = str(PROCESSING)  # the Python workers unpickle marineflow functions
    builder = (SparkSession.builder.master("local[2]").appName("marineflow-smoke")
               .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false")
               .config("spark.sql.session.timeZone", "UTC"))
    for key, value in DELTA_CONF.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    print("python {}".format(sys.version.split()[0]))
    try:
        with tempfile.TemporaryDirectory() as tmp:
            backfill_through_run_py(spark, Path(tmp))
        hot_path(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
