"""The SparkSession every stream and batch job starts from."""
from typing import Mapping, Optional

GCS_CONF = {
    "spark.hadoop.fs.gs.impl": "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem",
    "spark.hadoop.fs.AbstractFileSystem.gs.impl": "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS",
    "spark.hadoop.google.cloud.auth.type": "APPLICATION_DEFAULT",
    "spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version": "2",
    "spark.hadoop.mapreduce.fileoutputcommitter.cleanup.skipped": "true",
}

TARGET_FILE_BYTES = str(128 * 1024 * 1024)

# Delta Lake (design section 10, D2). Compaction is left to the decoupled lake-maintenance service
# (run.py maintain, hourly OPTIMIZE): measured live, auto compaction and optimized writes added a fixed
# 20-50 s to every 30 s micro-batch and made the Silver streams fall behind the feed.
DELTA_CONF = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.databricks.delta.optimizeWrite.enabled": "false",
    "spark.databricks.delta.autoCompact.enabled": "false",
    "spark.databricks.delta.optimize.maxFileSize": TARGET_FILE_BYTES,
}

BASE_CONF = {
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.streaming.metricsEnabled": "true",
    "spark.sql.shuffle.partitions": "8",  # sized for ~100 msg/s micro-batches; 200 (the default) meant 200 tiny tasks
}


def session_conf(extra: Optional[Mapping[str, str]] = None) -> dict:
    return {**BASE_CONF, **GCS_CONF, **DELTA_CONF, **(extra or {})}


def build_session(app_name: str, master: str, extra: Optional[Mapping[str, str]] = None):
    """The Kafka and Delta jars are baked into the image (/opt/spark/jars); the GCS connector jar comes
    from spark-submit (--jars and --driver-class-path)."""
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app_name).master(master)
    for key, value in session_conf(extra).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
