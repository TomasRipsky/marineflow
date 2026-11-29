"""Kafka vessel-metadata-bronze -> Silver vessel_metadata Parquet. Also rebuilt from Bronze by backfill."""
from marineflow.io import gcs, kafka
from marineflow.streams.batch import foreach_batch, new_batch_id, write_counted
from marineflow.streams.common import start_foreach_batch
from marineflow.transforms.silver import metadata

NAME = "silver_metadata"
APP_NAME = "MarineFlow-Silver-Metadata"
SPARK_CONF = {}


def _writer(cfg):
    def write(rows):
        gcs.append_parquet(rows, cfg.paths.silver_metadata, metadata.PARTITION_COLS)
    return write


def start(spark, cfg):
    source = kafka.read_stream(spark, cfg.kafka, cfg.topics.metadata_bronze, cfg.rates.silver_metadata)
    rows = kafka.parse_json(source, metadata.bronze_schema())

    def process(df, batch_id):
        return {"rows_written": write_counted(metadata.to_silver(df, batch_id), _writer(cfg))}

    return start_foreach_batch(rows, NAME, foreach_batch(NAME, process), cfg.checkpoints.silver_metadata)


def backfill(spark, cfg, partition_date=None):
    """Rebuild Silver from Bronze Parquet in one batch and return the rows written.

    Silver metadata is partitioned by processing date, so every rebuilt row lands in today's
    partition. It appends, so the target must be empty first or its rows are written twice.
    """
    bronze = gcs.read_parquet(spark, cfg.paths.bronze_metadata, partition_date)
    return write_counted(metadata.to_silver(bronze, new_batch_id()), _writer(cfg))
