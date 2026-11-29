"""Parquet datasets on GCS (or any Hadoop path), Hive-partitioned."""
from typing import Optional, Sequence


def append_parquet(df, path: str, partition_cols: Sequence[str], files_per_partition: int = 1) -> None:
    df.coalesce(files_per_partition).write.mode("append").partitionBy(*partition_cols).parquet(path)


def read_parquet(spark, path: str, partition_date: Optional[str] = None):
    """A whole dataset, or one partition_date of it (pruned, with the partition column kept)."""
    df = spark.read.parquet(path)
    if partition_date is not None:
        df = df.where(df["partition_date"] == partition_date)
    return df
