"""The SparkSession every stream and batch job starts from."""
from typing import Mapping, Optional

GCS_CONF = {
    "spark.hadoop.fs.gs.impl": "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem",
    "spark.hadoop.fs.AbstractFileSystem.gs.impl": "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS",
    "spark.hadoop.google.cloud.auth.type": "APPLICATION_DEFAULT",
    "spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version": "2",
    "spark.hadoop.mapreduce.fileoutputcommitter.cleanup.skipped": "true",
}

BASE_CONF = {
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.streaming.metricsEnabled": "true",
    "spark.jars.ivy": "/opt/spark/.ivy2",
}


def session_conf(extra: Optional[Mapping[str, str]] = None) -> dict:
    return {**BASE_CONF, **GCS_CONF, **(extra or {})}


def build_session(app_name: str, master: str, extra: Optional[Mapping[str, str]] = None):
    """The GCS connector jar itself comes from spark-submit (--jars and --driver-class-path)."""
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app_name).master(master)
    for key, value in session_conf(extra).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
