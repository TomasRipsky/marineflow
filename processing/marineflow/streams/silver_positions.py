"""Kafka vessel-positions-bronze -> Silver vessel_positions Parquet. Also rebuilt from Bronze by backfill."""
from marineflow.io import gcs, kafka
from marineflow.streams.batch import foreach_batch, new_batch_id, write_counted
from marineflow.streams.common import start_foreach_batch
from marineflow.transforms.silver import positions

NAME = "silver_positions"
APP_NAME = "MarineFlow-Silver-Positions"
SPARK_CONF = {}
FILES_PER_PARTITION = 2


def _writer(cfg):
    def write(rows):
        gcs.append_parquet(rows, cfg.paths.silver_positions, positions.PARTITION_COLS, FILES_PER_PARTITION)
    return write


def start(spark, cfg):
    source = kafka.read_stream(spark, cfg.kafka, cfg.topics.positions_bronze, cfg.rates.silver_positions)
    rows = kafka.parse_json(source, positions.bronze_schema())

    def process(df, batch_id):
        return {"rows_written": write_counted(positions.to_silver(df, batch_id), _writer(cfg))}

    return start_foreach_batch(rows, NAME, foreach_batch(NAME, process), cfg.checkpoints.silver_positions)


def backfill(spark, cfg, partition_date=None):
    """Rebuild Silver from Bronze Parquet in one batch and return the rows written.

    It appends, so the target range must be empty first or its rows are written twice.
    """
    bronze = gcs.read_parquet(spark, cfg.paths.bronze_positions, partition_date)
    return write_counted(positions.to_silver(bronze, new_batch_id()), _writer(cfg))
