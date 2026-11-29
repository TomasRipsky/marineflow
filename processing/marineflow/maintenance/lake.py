"""Upkeep of the Delta tables (design section 10, D3): OPTIMIZE, VACUUM, and the one-off Parquet conversion.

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


def convert_bronze(spark, cfg, log) -> Dict[str, str]:
    """CONVERT TO DELTA, in place, every Bronze table still in plain Parquet; returns table -> outcome.

    Idempotent: a table that already has a _delta_log, or has no files, is left alone. The conversion
    lists only data files: names starting with `_` or `.` (`_SUCCESS`, `_temporary/`) are not added
    to the table, and nothing is deleted. A later VACUUM does not touch them either.
    """
    outcome = {}
    for name, partitions in BRONZE_PARTITIONS.items():
        path = getattr(cfg.paths, name)
        names = lake.entries(spark, path)
        if not names:
            outcome[name] = "empty, skipped"
        elif lake.DELTA_LOG in names:
            outcome[name] = "already Delta, skipped"
        else:
            spark.sql("CONVERT TO DELTA parquet.`{}` PARTITIONED BY ({})".format(path, partitions))
            outcome[name] = "converted"
        log.info("convert", table=name, outcome=outcome[name])
    return outcome
