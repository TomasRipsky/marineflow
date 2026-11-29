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

# Delta Lake (design section 10, D2): optimized writes shuffle each write into few large files,
# auto compaction merges small ones after a commit, OPTIMIZE (run.py maintain) aims at the same size.
DELTA_CONF = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.databricks.delta.optimizeWrite.enabled": "true",
    "spark.databricks.delta.optimizeWrite.binSize": TARGET_FILE_BYTES,
    "spark.databricks.delta.autoCompact.enabled": "true",
    "spark.databricks.delta.autoCompact.maxFileSize": TARGET_FILE_BYTES,
    "spark.databricks.delta.optimize.maxFileSize": TARGET_FILE_BYTES,
}

BASE_CONF = {
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.streaming.metricsEnabled": "true",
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
