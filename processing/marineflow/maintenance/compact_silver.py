"""Silver partition compaction: merge the small Parquet files of one closed day into a few large ones.

The streams write one small file per micro-batch, and the BigQuery external tables then scan many
objects. Object stores have no atomic rename or overwrite, and reading a path while overwriting it
destroys the data, so:
  1. Snapshot the data files of the partition. Files that arrive later are never read, moved or deleted.
  2. Read exactly those files and write the compacted output to a staging directory OUTSIDE the table prefix.
  3. Verify schema and row count of the staged output against the snapshot; any mismatch aborts
     before the partition is touched.
  4. Write a manifest, move the staged files in, delete the snapshot files. A run that dies after
     step 3 is finished by the next one (roll forward, never lose data).

Run one compaction at a time. Errors are raised, never swallowed.

    spark-submit <GCS flags> /opt/spark/processing/marineflow/maintenance/compact_silver.py \
        [--date YYYY-MM-DD] [--dataset all|vessel_positions|vessel_metadata] [--dry-run]

with PYTHONPATH=/opt/spark/processing.
"""
import argparse
import json
import math
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone

from marineflow.logging import configure, get_logger

DATASETS = ("vessel_positions", "vessel_metadata")
STAGING_DIR = "_compaction_staging"     # sibling of the dataset folders, so outside every table prefix
DEFAULT_TARGET_MB = 256

log = get_logger("compact_silver")


def is_data_file(path):
    """Judges the file name only. It is applied to the direct children of a directory (list_files is
    not recursive), so in-progress output under _temporary/ is never listed in the first place."""
    name = path.rsplit("/", 1)[-1]
    return name.endswith(".parquet") and not name.startswith(("_", "."))


def partition_dir(base, dataset, day):
    return "{}/{}/partition_date={}".format(base, dataset, day)


def staging_root(base, dataset, day):
    return "{}/{}/{}/partition_date={}".format(base, STAGING_DIR, dataset, day)


def output_file_count(total_bytes, target_bytes):
    return max(1, math.ceil(total_bytes / target_bytes))


def utc_today():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def utc_yesterday():
    return (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")


class Storage:
    """Hadoop FileSystem calls, so the same code works for gs:// and for local paths in tests."""

    def __init__(self, spark):
        self._spark = spark
        self._jvm = spark._jvm
        self._conf = spark._jsc.hadoopConfiguration()

    def _path(self, p):
        return self._jvm.org.apache.hadoop.fs.Path(p)

    def _fs(self, p):
        return self._path(p).getFileSystem(self._conf)

    def exists(self, p):
        return self._fs(p).exists(self._path(p))

    def _children(self, d):
        return self._fs(d).listStatus(self._path(d)) if self.exists(d) else []

    def list_files(self, d):
        """Direct child files of a directory as (path, size)."""
        return [(s.getPath().toString(), s.getLen()) for s in self._children(d) if s.isFile()]

    def list_dirs(self, d):
        return [s.getPath().toString() for s in self._children(d) if s.isDirectory()]

    def rename(self, src, dst):
        if not self._fs(src).rename(self._path(src), self._path(dst)):
            raise RuntimeError("rename failed: {} -> {}".format(src, dst))

    def delete(self, p, recursive=False):
        self._fs(p).delete(self._path(p), recursive)

    def write_text(self, p, text):
        out = self._fs(p).create(self._path(p), True)
        out.write(bytearray(text.encode("utf-8")))
        out.close()

    def read_text(self, p):
        return self._spark.sparkContext.wholeTextFiles(p).collect()[0][1]


def apply_manifest(storage, manifest, run_dir):
    """Roll a commit forward: move staged files in, delete the originals, drop staging. Idempotent."""
    for src, dst in manifest["moves"]:
        if storage.exists(dst):
            continue
        if not storage.exists(src):
            raise RuntimeError("neither {} nor {} exist: manual repair needed, originals were not touched"
                               .format(src, dst))
        storage.rename(src, dst)
    for original in manifest["originals"]:
        if storage.exists(original):
            storage.delete(original)
    storage.delete(run_dir, recursive=True)


def recover(storage, root):
    """Finish what an interrupted run left behind. Staging without a manifest never reached the
    commit, so the partition is untouched and the staging is simply discarded."""
    for run_dir in storage.list_dirs(root):
        manifest_path = run_dir + "/manifest.json"
        if storage.exists(manifest_path):
            log.warning("finishing an interrupted compaction", run_dir=run_dir)
            apply_manifest(storage, json.loads(storage.read_text(manifest_path)), run_dir)
        else:
            log.warning("discarding unfinished staging", run_dir=run_dir)
            storage.delete(run_dir, recursive=True)


def _schema(df):
    return [(f.name, f.dataType.simpleString()) for f in df.schema.fields]


def compact(spark, storage, base, dataset, day, target_bytes=DEFAULT_TARGET_MB * 1024 * 1024,
            min_files=2, dry_run=False):
    if day >= utc_today():
        raise ValueError("{} is not a closed day (today is {} UTC): refusing to compact it".format(day, utc_today()))

    part = partition_dir(base, dataset, day)
    root = staging_root(base, dataset, day)
    recover(storage, root)

    files = [(p, s) for p, s in storage.list_files(part) if is_data_file(p)]
    summary = {"dataset": dataset, "day": day, "files_before": len(files)}
    if len(files) < min_files:
        log.info("nothing to compact", dataset=dataset, day=day, files=len(files))
        return dict(summary, status="skipped")

    paths = [p for p, _ in files]
    total_bytes = sum(s for _, s in files)
    run_id = uuid.uuid4().hex[:8]
    run_dir = "{}/{}".format(root, run_id)
    stage = run_dir + "/data"

    df = spark.read.option("mergeSchema", "true").parquet(*paths)
    expected = df.count()
    n_out = output_file_count(total_bytes, target_bytes)
    log.info("compacting", dataset=dataset, day=day, files=len(files), rows=expected,
             mb=round(total_bytes / 1048576, 1), files_out=n_out)

    df.coalesce(n_out).write.mode("errorifexists").parquet(stage)

    staged = spark.read.parquet(stage)
    if _schema(staged) != _schema(df) or staged.count() != expected:
        storage.delete(run_dir, recursive=True)
        raise RuntimeError("verification failed for {} {}: the compacted output does not match the {} source "
                           "files; the partition was not touched".format(dataset, day, len(files)))

    staged_files = sorted(p for p, _ in storage.list_files(stage) if is_data_file(p))
    if dry_run:
        storage.delete(run_dir, recursive=True)
        log.info("dry run OK, nothing changed", dataset=dataset, day=day, files_after=len(staged_files))
        return dict(summary, status="dry-run", files_after=len(staged_files), rows=expected)

    moves = [[src, "{}/compacted-{}-{:04d}.snappy.parquet".format(part, run_id, i)]
             for i, src in enumerate(staged_files)]
    manifest = {"run_id": run_id, "dataset": dataset, "day": day, "originals": paths, "moves": moves}
    storage.write_text(run_dir + "/manifest.json", json.dumps(manifest))
    apply_manifest(storage, manifest, run_dir)

    log.info("compaction done", dataset=dataset, day=day, files_after=len(moves))
    return dict(summary, status="compacted", files_after=len(moves), rows=expected)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Compact the small Parquet files of a closed Silver partition.")
    parser.add_argument("--date", default=None, help="partition_date to compact, YYYY-MM-DD (default: yesterday, UTC)")
    parser.add_argument("--dataset", default="all", choices=("all",) + DATASETS)
    parser.add_argument("--base", default=None, help="Silver root (default: gs://$GCS_BUCKET/silver)")
    parser.add_argument("--target-mb", type=int, default=DEFAULT_TARGET_MB, help="approximate size of each output file")
    parser.add_argument("--min-files", type=int, default=2, help="skip partitions with fewer data files")
    parser.add_argument("--dry-run", action="store_true", help="write and verify the compacted output, then discard it")
    return parser.parse_args(argv)


def main(argv=None):
    from marineflow.spark import build_session

    configure()
    args = parse_args(argv)
    bucket = os.getenv("GCS_BUCKET")
    base = args.base or ("gs://{}/silver".format(bucket) if bucket else None)
    if not base:
        log.error("set GCS_BUCKET or pass --base")
        return 2
    day = args.date or utc_yesterday()
    datasets = DATASETS if args.dataset == "all" else (args.dataset,)

    spark = build_session("MarineFlow-Compact-Silver", os.getenv("SPARK_MASTER", "local[2]"))
    try:
        storage = Storage(spark)
        for dataset in datasets:
            result = compact(spark, storage, base, dataset, day, target_bytes=args.target_mb * 1024 * 1024,
                             min_files=args.min_files, dry_run=args.dry_run)
            log.info("result", **result)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
