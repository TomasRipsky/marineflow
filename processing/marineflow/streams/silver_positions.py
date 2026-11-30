"""Kafka vessel-positions-bronze -> Silver vessel_positions Delta. Also rebuilt from Bronze by backfill."""
from marineflow.io import kafka, lake
from marineflow.streams.batch import foreach_batch, new_batch_id, write_counted
from marineflow.streams.common import start_foreach_batch
from marineflow.transforms.silver import positions

NAME = "silver_positions"
APP_NAME = "MarineFlow-Silver-Positions"
SPARK_CONF = {}


def start(spark, cfg):
    writer = lake.writer_id(NAME, cfg.checkpoints.silver_positions)
    lake.require_delta_or_empty(spark, cfg.paths.silver_positions)
    source = kafka.read_stream(spark, cfg.kafka, cfg.topics.positions_bronze, cfg.rates.silver_positions)
    rows = kafka.parse_json(source, positions.bronze_schema())

    def process(df, batch_id, epoch_id):
        def write(silver):
            lake.append(silver, cfg.paths.silver_positions, positions.PARTITION_COLS, writer, epoch_id)
        return {"rows_written": write_counted(positions.to_silver(df, batch_id), write)}

    return start_foreach_batch(rows, NAME, foreach_batch(NAME, process), cfg.checkpoints.silver_positions)


def backfill(spark, cfg, partition_date=None):
    """Rebuild Silver from Bronze in one batch and return the rows written.

    Every partition_date the rebuild produces is replaced as a whole (lake.overwrite_partitions), so
    a re-run gives the same table, and days outside the range are left alone.
    """
    bronze = lake.read(spark, cfg.paths.bronze_positions, partition_date)

    def write(silver):
        lake.overwrite_partitions(silver, cfg.paths.silver_positions, positions.PARTITION_COLS)
    return write_counted(positions.to_silver(bronze, new_batch_id()), write)
