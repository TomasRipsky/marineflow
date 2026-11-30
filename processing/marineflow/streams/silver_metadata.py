"""Kafka vessel-metadata-bronze -> Silver vessel_metadata Delta. Also rebuilt from Bronze by backfill."""
from marineflow.io import kafka, lake
from marineflow.streams.batch import foreach_batch, new_batch_id, write_counted
from marineflow.streams.common import start_foreach_batch
from marineflow.transforms.silver import metadata

NAME = "silver_metadata"
APP_NAME = "MarineFlow-Silver-Metadata"
SPARK_CONF = {}


def start(spark, cfg):
    writer = lake.writer_id(NAME, cfg.checkpoints.silver_metadata)
    lake.require_delta_or_empty(spark, cfg.paths.silver_metadata)
    source = kafka.read_stream(spark, cfg.kafka, cfg.topics.metadata_bronze, cfg.rates.silver_metadata)
    rows = kafka.parse_json(source, metadata.bronze_schema())

    def process(df, batch_id, epoch_id):
        def write(silver):
            lake.append(silver, cfg.paths.silver_metadata, metadata.PARTITION_COLS, writer, epoch_id)
        return {"rows_written": write_counted(metadata.to_silver(df, batch_id), write)}

    return start_foreach_batch(rows, NAME, foreach_batch(NAME, process), cfg.checkpoints.silver_metadata)


def backfill(spark, cfg, partition_date=None):
    """Rebuild Silver from Bronze in one batch and return the rows written.

    Silver metadata is partitioned by processing date, so every rebuilt row lands in today's
    partition, which is replaced as a whole (lake.overwrite_partitions): a re-run gives the same
    table, and rows the stream wrote today are replaced too, so run it with silver_metadata stopped.
    """
    bronze = lake.read(spark, cfg.paths.bronze_metadata, partition_date)

    def write(silver):
        lake.overwrite_partitions(silver, cfg.paths.silver_metadata, metadata.PARTITION_COLS)
    return write_counted(metadata.to_silver(bronze, new_batch_id()), write)
