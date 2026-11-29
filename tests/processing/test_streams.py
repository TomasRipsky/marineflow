"""Stream wiring on real Spark with local Delta tables: the foreachBatch wrapper and the backfill path."""
from datetime import datetime

import pytest

from marineflow import config
from marineflow.io import lake
from marineflow.streams import batch, silver_metadata, silver_positions
from marineflow.transforms.silver import metadata, positions

pytestmark = pytest.mark.spark


@pytest.fixture
def cfg(tmp_path):
    return config.load({"OUTPUT_ROOT": str(tmp_path / "out"), "CHECKPOINT_ROOT": str(tmp_path / "cp")})


def write_bronze_position(spark, cfg, day):
    from pyspark.sql import functions as F

    t = datetime.fromisoformat(day + "T10:00:00")
    row = {"MMSI": "224000001", "ShipName": "SHIP", "Latitude": 41.3, "Longitude": 2.1, "Sog": 10.0,
           "TrueHeading": 90, "NavigationalStatus": 0, "time_utc": t, "ingestion_timestamp": t, "_batch_id": "b"}
    df = spark.createDataFrame([row], positions.bronze_schema()).withColumn("partition_date", F.lit(day).cast("date"))
    lake.append(df, cfg.paths.bronze_positions, ["partition_date"], "test", int(day.replace("-", "")))


def test_foreach_batch_skips_empty_batches(spark):
    calls = []
    callback = batch.foreach_batch("test", lambda df, batch_id, epoch: calls.append((batch_id, epoch)) or {})
    callback(spark.range(0), 0)
    callback(spark.range(3), 1)
    assert len(calls) == 1 and len(calls[0][0]) == 8 and calls[0][1] == 1


def test_write_counted_skips_the_write_when_empty(spark):
    written = []
    assert batch.write_counted(spark.range(0), written.append) == 0
    assert batch.write_counted(spark.range(2), written.append) == 2
    assert len(written) == 1


def test_backfill_rebuilds_one_day_of_silver_positions(spark, cfg):
    for day in ("2026-11-01", "2026-11-02"):
        write_bronze_position(spark, cfg, day)
    assert silver_positions.backfill(spark, cfg, "2026-11-02") == 1
    silver = lake.read(spark, cfg.paths.silver_positions)
    assert [str(r.partition_date) for r in silver.select("partition_date").collect()] == ["2026-11-02"]
    assert "dq_flags" in silver.columns


def test_backfill_rerun_replaces_its_days_and_keeps_the_others(spark, cfg):
    for day in ("2026-11-01", "2026-11-02"):
        write_bronze_position(spark, cfg, day)
    assert silver_positions.backfill(spark, cfg) == 2
    assert silver_positions.backfill(spark, cfg) == 2
    assert silver_positions.backfill(spark, cfg, "2026-11-02") == 1
    assert lake.read(spark, cfg.paths.silver_positions).count() == 2


def test_backfill_of_an_empty_range_writes_nothing(spark, cfg):
    write_bronze_position(spark, cfg, "2026-11-01")
    assert silver_positions.backfill(spark, cfg, "2030-01-01") == 0


def test_backfill_silver_metadata(spark, cfg):
    from pyspark.sql import functions as F

    row = {"MMSI": "224000001", "Type": 70, "ImoNumber": 9074729, "MaximumStaticDraught": 7.5}
    df = spark.createDataFrame([row], metadata.bronze_schema()).withColumn("partition_date", F.current_date())
    lake.append(df, cfg.paths.bronze_metadata, ["partition_date"], "test", 0)
    assert silver_metadata.backfill(spark, cfg) == 1
    assert silver_metadata.backfill(spark, cfg) == 1
    silver = lake.read(spark, cfg.paths.silver_metadata)
    assert silver.count() == 1 and silver.first().imo_number == "9074729"
