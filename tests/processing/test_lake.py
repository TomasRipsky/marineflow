"""The Delta lake on real Spark with local tables: exactly-once appends, maintenance, the Parquet conversion."""
from types import SimpleNamespace

import pytest

from marineflow import config, run
from marineflow.io import lake
from marineflow.maintenance import lake as maintenance

pytestmark = pytest.mark.spark


class Log:
    def __init__(self):
        self.lines = []

    def info(self, event, **fields):
        self.lines.append((event, fields))


@pytest.fixture
def cfg(tmp_path):
    return config.load({"OUTPUT_ROOT": str(tmp_path / "out"), "CHECKPOINT_ROOT": str(tmp_path / "cp"),
                        "STOP_MARKER_DIR": str(tmp_path / "run")})


def rows(spark, n, day="2026-11-01"):
    from pyspark.sql import functions as F

    return spark.range(n).withColumn("partition_date", F.lit(day).cast("date"))


def data_files(path):
    return [f for f in path.rglob("*.parquet") if "_delta_log" not in f.parts]


def test_a_replayed_epoch_writes_nothing_twice(spark, tmp_path):
    path = str(tmp_path / "t")
    lake.append(rows(spark, 5), path, ["partition_date"], "stream", 7)
    lake.append(rows(spark, 5), path, ["partition_date"], "stream", 7)
    assert lake.read(spark, path).count() == 5
    lake.append(rows(spark, 3), path, ["partition_date"], "stream", 8)
    lake.append(rows(spark, 2), path, ["partition_date"], "other_stream", 7)
    assert lake.read(spark, path).count() == 10


def test_writers_refuse_plain_parquet(spark, tmp_path):
    path = str(tmp_path / "t")
    lake.require_delta_or_empty(spark, path)
    rows(spark, 1).write.partitionBy("partition_date").parquet(path)
    with pytest.raises(RuntimeError, match="not a Delta table"):
        lake.require_delta_or_empty(spark, path)


def test_recent_partition_dates_come_from_the_log(spark, tmp_path):
    path = str(tmp_path / "t")
    for version, day in enumerate(("2026-11-01", "2026-11-03", "2026-11-02")):
        lake.append(rows(spark, 1, day), path, ["partition_date"], "s", version)
    assert lake.recent_partition_dates(spark, path, 2) == ["2026-11-02", "2026-11-03"]


def test_optimize_compacts_the_recent_partitions(spark, tmp_path):
    path = tmp_path / "t"
    spark.conf.set("spark.databricks.delta.autoCompact.enabled", "false")
    try:
        for version in range(6):
            lake.append(rows(spark, 10).repartition(2), str(path), ["partition_date"], "s", version)
    finally:
        spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")
    before = len(lake.read(spark, str(path)).inputFiles())
    assert maintenance.optimize_recent(spark, str(path)) == ["2026-11-01"]
    assert before > 1 and len(lake.read(spark, str(path)).inputFiles()) == 1
    assert lake.read(spark, str(path)).count() == 60


def test_a_cycle_vacuums_once_a_day_and_skips_non_delta_tables(spark, cfg, monkeypatch):
    lake.append(rows(spark, 1), cfg.paths.silver_positions, ["partition_date"], "s", 0)
    vacuumed, now = [], [1.8e9]
    monkeypatch.setattr(maintenance, "vacuum", lambda s, path: vacuumed.append(path))
    state = maintenance.VacuumState(cfg.stop_marker_dir + "/state.json", clock=lambda: now[0])
    log = Log()
    maintenance.run_cycle(spark, cfg, state, log)
    maintenance.run_cycle(spark, cfg, state, log)
    now[0] += maintenance.VACUUM_EVERY_SECONDS
    maintenance.run_cycle(spark, cfg, state, log)
    assert vacuumed == [cfg.paths.silver_positions] * 2
    assert sum(1 for event, _ in log.lines if event == "not a Delta table yet, skipped") == 3 * 5


def test_vacuum_keeps_seven_days(spark, tmp_path, monkeypatch):
    calls = []

    class FakeTable:
        def vacuum(self, hours):
            calls.append(hours)

    import delta.tables
    monkeypatch.setattr(delta.tables.DeltaTable, "forPath", staticmethod(lambda s, p: FakeTable()))
    maintenance.vacuum(spark, str(tmp_path))
    assert calls == [168]


def test_init_converts_bronze_keeping_every_row_and_leaving_committer_leftovers_alone(spark, cfg, tmp_path):
    from pyspark.sql import functions as F

    bronze = tmp_path / "out" / "bronze" / "vessel_positions"
    (rows(spark, 4).withColumn("partition_hour", F.lit(10))
     .write.partitionBy("partition_date", "partition_hour").parquet(str(bronze)))
    leftover = bronze / "_temporary" / "0" / "_temporary" / "attempt_1" / "partition_date=2026-11-02"
    leftover.mkdir(parents=True)
    rows(spark, 9).toPandas().to_parquet(str(leftover / "part-00000.parquet"))
    assert (bronze / "_SUCCESS").exists()

    log = Log()
    outcome = maintenance.init_lake(spark, cfg, log)
    assert outcome["bronze_positions"].startswith("converted; added columns: Cog")
    assert outcome["bronze_metadata"] == "created empty"
    table = lake.read(spark, str(bronze))
    assert table.count() == 4
    assert dict(table.dtypes)["partition_date"] == "date"
    assert (bronze / "_SUCCESS").exists() and (leftover / "part-00000.parquet").exists()
    assert set(maintenance.init_lake(spark, cfg, log).values()) == {"already Delta"}


def test_init_creates_missing_tables_with_the_writers_schema(spark, cfg):
    from marineflow.transforms.silver import positions

    outcome = maintenance.init_lake(spark, cfg, Log())
    assert set(outcome.values()) == {"created empty"}
    silver = lake.read(spark, cfg.paths.silver_positions)
    assert silver.count() == 0
    expected = positions.to_silver(spark.createDataFrame([], positions.bronze_schema()), "x").schema
    assert [f.name for f in silver.schema] == [f.name for f in expected]
    assert "dq_flags" in silver.columns


def test_missing_columns_lists_new_columns_only_case_insensitively():
    from pyspark.sql.types import StringType, StructField, StructType, TimestampType

    old = StructType([StructField("mmsi", StringType()), StructField("Name", StringType())])
    new = StructType([StructField("MMSI", StringType()), StructField("name", StringType()),
                      StructField("event_timestamp", TimestampType())])
    assert maintenance.missing_columns(old, new) == [("event_timestamp", "timestamp")]
    assert maintenance.missing_columns(new, new) == []


def test_init_adds_the_columns_a_writer_gained_and_old_rows_read_null(spark, cfg):
    from marineflow.transforms.silver import metadata

    maintenance.init_lake(spark, cfg, Log())
    path = cfg.paths.silver_metadata
    current = lake.read(spark, path)
    old = current.drop("event_timestamp", "message_type")
    # Recreate the table as it was before the message time and type existed, with one row.
    old.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("partition_date").save(path)
    row = metadata.to_silver(spark.createDataFrame([{"MMSI": "224000001"}], metadata.bronze_schema()), "s")
    row.drop("event_timestamp", "message_type").write.format("delta").mode("append").save(path)

    outcome = maintenance.init_lake(spark, cfg, Log())
    assert outcome["silver_metadata"] == "added columns: event_timestamp, message_type"
    table = lake.read(spark, path)
    assert dict(table.dtypes)["event_timestamp"] == "timestamp"
    assert table.where("event_timestamp is null").count() == 1
    # the writer's append (no schema evolution) now succeeds
    row.write.format("delta").mode("append").save(path)
    assert maintenance.init_lake(spark, cfg, Log())["silver_metadata"] == "already Delta"


def test_init_refuses_silver_parquet_written_before_the_package(spark, cfg):
    rows(spark, 2).write.parquet(cfg.paths.silver_positions)
    with pytest.raises(RuntimeError, match="backfill"):
        maintenance.init_lake(spark, cfg, Log())


def test_maintain_once_runs_one_cycle(monkeypatch, cfg):
    cycles = []
    monkeypatch.setattr(maintenance, "run_cycle", lambda *a: cycles.append(a))
    run.maintain(None, cfg, once=True, should_stop=pytest.fail, log=Log())
    assert len(cycles) == 1


def test_maintain_loops_until_the_stop_marker(monkeypatch, cfg):
    cycles = []
    monkeypatch.setattr(maintenance, "run_cycle", lambda *a: cycles.append(a))
    run.maintain(None, cfg, once=False, should_stop=lambda: len(cycles) >= 3, log=Log(), interval=0)
    assert len(cycles) == 3


def test_paths_and_tables_agree():
    cfg = SimpleNamespace(paths=config.load({"GCS_BUCKET": "b"}).paths)
    assert set(maintenance.BRONZE_PARTITIONS) <= set(maintenance.tables(cfg))
    assert len(maintenance.tables(cfg)) == 6


def test_writer_id_changes_with_the_checkpoint():
    first = lake.writer_id("silver_positions", "gs://b/checkpoints/silver_positions_v2")
    assert first == lake.writer_id("silver_positions", "gs://b/checkpoints/silver_positions_v2")
    assert first != lake.writer_id("silver_positions", "gs://b/checkpoints/silver_positions_v3")
    assert first.startswith("silver_positions-")
