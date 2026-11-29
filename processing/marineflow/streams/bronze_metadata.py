"""Kafka vessel-metadata -> Bronze Parquet (+ rejects) and Kafka vessel-metadata-bronze."""
from marineflow.io import gcs, kafka
from marineflow.streams.batch import foreach_batch, write_counted
from marineflow.streams.common import start_foreach_batch
from marineflow.transforms.bronze import metadata

NAME = "bronze_metadata"
APP_NAME = "MarineFlow-Bronze-Metadata"
SPARK_CONF = {}


def start(spark, cfg):
    source = kafka.read_stream(spark, cfg.kafka, cfg.topics.metadata, cfg.rates.bronze_metadata)
    messages = kafka.parse_json(source, metadata.landing_schema())

    def publish(rows):
        gcs.append_parquet(rows, cfg.paths.bronze_metadata, metadata.PARTITION_COLS)
        kafka.write_batch(rows, cfg.kafka, cfg.topics.metadata_bronze, key_col="MMSI")

    def quarantine(rows):
        gcs.append_parquet(rows, cfg.paths.bronze_metadata_rejected, metadata.PARTITION_COLS)

    def process(df, batch_id):
        accepted, rejected = metadata.to_bronze(df, batch_id, cfg.pipeline_version)
        return {"rows_written": write_counted(accepted, publish),
                "rows_rejected": write_counted(rejected, quarantine)}

    return start_foreach_batch(messages, NAME, foreach_batch(NAME, process), cfg.checkpoints.bronze_metadata)
