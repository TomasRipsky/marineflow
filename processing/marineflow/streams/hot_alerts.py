"""Kafka vessel-positions-bronze -> per-vessel state -> Kafka vessel-alerts. No GCS, no BigQuery."""
from marineflow.io import kafka
from marineflow.streams.common import TRIGGER
from marineflow.transforms.hot import alerts

NAME = "hot_alerts"
APP_NAME = "MarineFlow-Hot-Alerts"
SPARK_CONF = {"spark.sql.shuffle.partitions": "4"}


def start(spark, cfg):
    from pyspark.sql.streaming.state import GroupStateTimeout

    source = kafka.read_stream(spark, cfg.kafka, cfg.topics.positions_bronze)
    positions = kafka.parse_json(source, alerts.source_schema())
    raised = positions.groupBy("MMSI").applyInPandasWithState(
        alerts.process_vessel,
        outputStructType=alerts.output_schema(),
        stateStructType=alerts.state_schema(),
        outputMode="append",
        timeoutConf=GroupStateTimeout.ProcessingTimeTimeout,
    )
    return (kafka.to_records(raised, key_col="mmsi").writeStream.format("kafka")
            .option("kafka.bootstrap.servers", cfg.kafka.bootstrap_servers)
            .option("topic", cfg.topics.alerts)
            .option("checkpointLocation", cfg.checkpoints.hot_alerts)
            .queryName(NAME)
            .trigger(processingTime=TRIGGER)
            .start())
