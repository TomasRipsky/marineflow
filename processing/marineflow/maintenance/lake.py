"""Upkeep of the Delta tables (design section 10, D3): OPTIMIZE, VACUUM, and the one-off lake initialisation.

`run.py maintain` calls run_cycle every hour: OPTIMIZE (bin-packing) on the newest partitions of every
table, and once a day VACUUM with 7 days of retention. Delta's optimistic concurrency makes both safe
while the streams keep appending. The time of the last VACUUM is kept in a small JSON state file.
"""
import json
import os
import time
from typing import Callable, Dict, List

from marineflow.io import lake

RECENT_PARTITIONS = 2
VACUUM_RETENTION_HOURS = 168
VACUUM_EVERY_SECONDS = 24 * 3600

# Partition columns of the Bronze tables as `CONVERT TO DELTA` needs them, by Paths field.
BRONZE_PARTITIONS = {
    "bronze_positions": "partition_date DATE, partition_hour INT",
    "bronze_metadata": "partition_date DATE",
    "bronze_positions_rejected": "partition_date DATE",
    "bronze_metadata_rejected": "partition_date DATE",
}


def tables(cfg) -> Dict[str, str]:
    """Every Delta table of the lake: Paths field -> path."""
    return dict(vars(cfg.paths))


def optimize_recent(spark, path: str) -> List[str]:
    """Compact the newest partitions of one table; returns the partition_date values it covered."""
    from delta.tables import DeltaTable

    dates = lake.recent_partition_dates(spark, path, RECENT_PARTITIONS)
    if dates:
        condition = "partition_date IN ({})".format(", ".join("'{}'".format(d) for d in dates))
        DeltaTable.forPath(spark, path).optimize().where(condition).executeCompaction()
    return dates


def vacuum(spark, path: str) -> None:
    from delta.tables import DeltaTable

    DeltaTable.forPath(spark, path).vacuum(VACUUM_RETENTION_HOURS)


class VacuumState:
    """When VACUUM last ran, in a JSON file that survives container restarts."""

    def __init__(self, path: str, clock: Callable[[], float] = time.time):
        self.path, self.clock = path, clock

    def last_run(self) -> float:
        try:
            with open(self.path) as handle:
                return float(json.load(handle)["last_vacuum"])
        except (OSError, ValueError, KeyError):
            return 0.0

    def due(self) -> bool:
        return self.clock() - self.last_run() >= VACUUM_EVERY_SECONDS

    def record(self) -> None:
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        with open(self.path, "w") as handle:
            json.dump({"last_vacuum": self.clock()}, handle)


def run_cycle(spark, cfg, state: VacuumState, log) -> None:
    """One maintenance pass over every table that is already Delta (the others are skipped)."""
    with_vacuum = state.due()
    for name, path in tables(cfg).items():
        if not lake.is_delta(spark, path):
            log.info("not a Delta table yet, skipped", table=name)
            continue
        dates = optimize_recent(spark, path)
        log.info("optimized", table=name, partition_dates=dates)
        if with_vacuum:
            vacuum(spark, path)
            log.info("vacuumed", table=name, retention_hours=VACUUM_RETENTION_HOURS)
    if with_vacuum:
        state.record()


def empty_tables(spark, cfg) -> Dict[str, tuple]:
    """Paths field -> (empty DataFrame with exactly the schema the streams write, partition columns).
    The schemas come from running the real transforms on empty input, so they cannot drift from the writers."""
    from marineflow.transforms.bronze import metadata as bronze_metadata
    from marineflow.transforms.bronze import positions as bronze_positions
    from marineflow.transforms.silver import metadata as silver_metadata
    from marineflow.transforms.silver import positions as silver_positions

    def empty(schema):
        return spark.createDataFrame([], schema)

    positions, positions_rejected = bronze_positions.to_bronze(
        empty(bronze_positions.landing_schema()), "init", cfg.pipeline_version, cfg.paths.bronze_positions)
    metadata, metadata_rejected = bronze_metadata.to_bronze(
        empty(bronze_metadata.landing_schema()), "init", cfg.pipeline_version)
    return {
        "bronze_positions": (positions, bronze_positions.PARTITION_COLS),
        "bronze_positions_rejected": (positions_rejected, bronze_positions.REJECT_PARTITION_COLS),
        "bronze_metadata": (metadata, bronze_metadata.PARTITION_COLS),
        "bronze_metadata_rejected": (metadata_rejected, bronze_metadata.PARTITION_COLS),
        "silver_positions": (silver_positions.to_silver(empty(silver_positions.bronze_schema()), "init"),
                             silver_positions.PARTITION_COLS),
        "silver_metadata": (silver_metadata.to_silver(empty(silver_metadata.bronze_schema()), "init"),
                            silver_metadata.PARTITION_COLS),
    }


def missing_columns(existing, wanted) -> List[tuple]:
    """(name, Spark SQL type) of the top-level columns in `wanted` that `existing` lacks, in `wanted` order.
    Names compare case-insensitively, as Spark resolves them."""
    have = {field.name.lower() for field in existing.fields}
    return [(field.name, field.dataType.simpleString()) for field in wanted.fields if field.name.lower() not in have]


def _add_missing_columns(spark, path: str, wanted) -> str:
    """Add the columns of `wanted` the Delta table at path lacks; returns what was done ("" for nothing)."""
    added = missing_columns(spark.read.format("delta").load(path).schema, wanted)
    if not added:
        return ""
    spark.sql("ALTER TABLE delta.`{}` ADD COLUMNS ({})".format(
        path, ", ".join("`{}` {}".format(n, t) for n, t in added)))
    return "added columns: " + ", ".join(n for n, _ in added)


def init_lake(spark, cfg, log) -> Dict[str, str]:
    """Make every table of the lake a Delta table; returns table -> outcome. Idempotent.

    - already Delta: every column the writers now produce and the table lacks is added (nullable, existing
      rows read it as null) with ALTER TABLE ... ADD COLUMNS; nothing else changes. The streams append
      without schema evolution, so this is the one-off step after a writer gains a column;
    - Bronze still in plain Parquet: CONVERT TO DELTA in place. Only data files are added (`_SUCCESS` and
      `_temporary/` leftovers are not), and nothing is deleted;
    - missing or empty: created empty, with the writers' schema, so BigQuery can create its BigLake table
      before the first row arrives;
    - Silver still in plain Parquet: refused. Its schema predates the package; remove it and rebuild it
      with `run.py backfill`.

    Run it with every writer stopped.
    """
    outcome = {}
    for name, (df, partition_cols) in empty_tables(spark, cfg).items():
        path = getattr(cfg.paths, name)
        names = lake.entries(spark, path)
        if lake.DELTA_LOG in names:
            outcome[name] = _add_missing_columns(spark, path, df.schema) or "already Delta"
        elif any(not n.startswith(("_", ".")) for n in names):
            if name not in BRONZE_PARTITIONS:
                raise RuntimeError("{} holds Parquet written before the package; remove it and run backfill".format(path))
            spark.sql("CONVERT TO DELTA parquet.`{}` PARTITIONED BY ({})".format(path, BRONZE_PARTITIONS[name]))
            added = _add_missing_columns(spark, path, df.schema)
            outcome[name] = "converted" + ("; " + added if added else "")
        else:
            df.write.format("delta").mode("append").partitionBy(*partition_cols).save(path)
            outcome[name] = "created empty"
        log.info("init", table=name, outcome=outcome[name])
    return outcome
