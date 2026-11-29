"""Kafka source and sinks. Messages are keyed by MMSI so each vessel stays in one partition, in order."""
from typing import Optional


def read_stream(spark, kafka_cfg, topic: str, max_offsets: Optional[int] = None):
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_cfg.bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", kafka_cfg.starting_offsets)
        # Tolerates offset gaps (topic recreated, retention passed) instead of stopping the stream.
        .option("failOnDataLoss", "false")
    )
    if max_offsets is not None:
        reader = reader.option("maxOffsetsPerTrigger", max_offsets)
    return reader.load()


def parse_json(df, schema):
    """Kafka value (JSON text) -> one column per schema field."""
    from pyspark.sql import functions as F

    return (df.select(F.from_json(F.col("value").cast("string"), schema).alias("data"))
            .select("data.*"))


def to_records(df, key_col: str):
    """key = key_col as text, value = the whole row as JSON."""
    from pyspark.sql import functions as F

    return df.select(F.col(key_col).cast("string").alias("key"),
                     F.to_json(F.struct(*df.columns)).alias("value"))


def write_batch(df, kafka_cfg, topic: str, key_col: str) -> None:
    (to_records(df, key_col).write.format("kafka")
     .option("kafka.bootstrap.servers", kafka_cfg.bootstrap_servers)
     .option("topic", topic)
     .save())
