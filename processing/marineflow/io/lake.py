"""The lake: Delta tables on GCS (or any Hadoop path), partitioned like the Hive layout they replace."""
import hashlib
import re
from typing import List, Optional, Sequence

DELTA_LOG = "_delta_log"
_PARTITION_DATE = re.compile(r"/partition_date=(\d{4}-\d{2}-\d{2})/")


def writer_id(stream: str, checkpoint: str) -> str:
    """Delta txnAppId of a stream: its name plus a hash of its checkpoint location. A new checkpoint
    restarts the epochs at 0, so it must also be a new writer, or its batches would be skipped as replays."""
    return "{}-{}".format(stream, hashlib.sha1(checkpoint.encode("utf-8")).hexdigest()[:12])


def append(df, path: str, partition_cols: Sequence[str], app_id: str, version: int) -> None:
    """Append one micro-batch exactly once: Delta records (app_id, version) in the same commit and
    skips a later write whose version is not higher, so a batch replayed after a crash adds nothing.
    app_id comes from writer_id() and version is the foreachBatch epoch id.

    A micro-batch is small (a few thousand rows), so it is written as one file per partition; the
    hourly OPTIMIZE of run.py maintain merges those files."""
    (df.coalesce(1).write.format("delta").mode("append").partitionBy(*partition_cols)
     .option("txnAppId", app_id).option("txnVersion", version)
     .save(path))


def overwrite_partitions(df, path: str, partition_cols: Sequence[str]) -> None:
    """Replace exactly the partitions df has rows for, in one commit, and leave every other one alone.
    Running the same batch job twice therefore gives the same table."""
    (df.write.format("delta").mode("overwrite").option("partitionOverwriteMode", "dynamic")
     .partitionBy(*partition_cols).save(path))


def read(spark, path: str, partition_date: Optional[str] = None):
    """A whole table, or one partition_date of it (pruned through the Delta log)."""
    df = spark.read.format("delta").load(path)
    if partition_date is not None:
        df = df.where(df["partition_date"] == partition_date)
    return df


def _fs(spark, path):
    jvm = spark.sparkContext._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    return hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), hadoop_path, jvm


def is_delta(spark, path: str) -> bool:
    fs, hadoop_path, jvm = _fs(spark, path)
    return fs.exists(jvm.org.apache.hadoop.fs.Path(hadoop_path, DELTA_LOG))


def entries(spark, path: str) -> List[str]:
    """Names directly under path ([] when it does not exist)."""
    fs, hadoop_path, _ = _fs(spark, path)
    if not fs.exists(hadoop_path):
        return []
    return [status.getPath().getName() for status in fs.listStatus(hadoop_path)]


def require_delta_or_empty(spark, path: str) -> None:
    """Refuse to start a writer on plain Parquet: Delta would ignore those files, and a later VACUUM
    would delete them. Initialise the lake first (run.py init)."""
    names = entries(spark, path)
    if names and DELTA_LOG not in names:
        raise RuntimeError("{} holds files but is not a Delta table; initialise it first (run.py init)".format(path))


def recent_partition_dates(spark, path: str, count: int) -> List[str]:
    """The newest `count` partition_date values, read from the file list in the Delta log (no data scan)."""
    files = spark.read.format("delta").load(path).inputFiles()
    dates = {match.group(1) for match in map(_PARTITION_DATE.search, files) if match}
    return sorted(dates)[-count:]
