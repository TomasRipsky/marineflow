"""Kafka vessel-positions -> Bronze Parquet (+ rejects) and Kafka vessel-positions-bronze."""
from marineflow.io import gcs, kafka
from marineflow.streams.batch import foreach_batch, write_counted
from marineflow.streams.common import start_foreach_batch
from marineflow.transforms.bronze import positions

NAME = "bronze_positions"
APP_NAME = "MarineFlow-Bronze-Positions"
SPARK_CONF = {}


def start(spark, cfg):
    source = kafka.read_stream(spark, cfg.kafka, cfg.topics.positions, cfg.rates.bronze_positions)
    messages = kafka.parse_json(source, positions.landing_schema())

    def publish(rows):
        gcs.append_parquet(rows, cfg.paths.bronze_positions, positions.PARTITION_COLS)
        kafka.write_batch(rows, cfg.kafka, cfg.topics.positions_bronze, key_col="MMSI")

    def quarantine(rows):
        gcs.append_parquet(rows, cfg.paths.bronze_positions_rejected, positions.REJECT_PARTITION_COLS)

    def process(df, batch_id):
        accepted, rejected = positions.to_bronze(df, batch_id, cfg.pipeline_version, cfg.paths.bronze_positions)
        return {"rows_written": write_counted(accepted, publish),
                "rows_rejected": write_counted(rejected, quarantine)}

    return start_foreach_batch(messages, NAME, foreach_batch(NAME, process), cfg.checkpoints.bronze_positions)
