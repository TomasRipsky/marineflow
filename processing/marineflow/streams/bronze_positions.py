"""Kafka vessel-positions -> Bronze Delta (+ rejects) and Kafka vessel-positions-bronze.

The Delta writes are exactly-once (lake.append); the Kafka write stays at-least-once.
"""
from marineflow.io import kafka, lake
from marineflow.streams.batch import foreach_batch, write_counted
from marineflow.streams.common import start_foreach_batch
from marineflow.transforms.bronze import positions

NAME = "bronze_positions"
APP_NAME = "MarineFlow-Bronze-Positions"
SPARK_CONF = {}


def start(spark, cfg):
    writer = lake.writer_id(NAME, cfg.checkpoints.bronze_positions)
    paths = cfg.paths
    for path in (paths.bronze_positions, paths.bronze_positions_rejected):
        lake.require_delta_or_empty(spark, path)
    source = kafka.read_stream(spark, cfg.kafka, cfg.topics.positions, cfg.rates.bronze_positions)
    messages = kafka.parse_json(source, positions.landing_schema())

    def process(df, batch_id, epoch_id):
        accepted, rejected = positions.to_bronze(df, batch_id, cfg.pipeline_version, paths.bronze_positions)

        def publish(rows):
            lake.append(rows, paths.bronze_positions, positions.PARTITION_COLS, writer, epoch_id)
            kafka.write_batch(rows, cfg.kafka, cfg.topics.positions_bronze, key_col="MMSI")

        def quarantine(rows):
            lake.append(rows, paths.bronze_positions_rejected, positions.REJECT_PARTITION_COLS, writer, epoch_id)

        return {"rows_written": write_counted(accepted, publish),
                "rows_rejected": write_counted(rejected, quarantine)}

    return start_foreach_batch(messages, NAME, foreach_batch(NAME, process), cfg.checkpoints.bronze_positions)
