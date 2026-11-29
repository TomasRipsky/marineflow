"""Every environment variable the streams read, read once into frozen dataclasses.

Names and defaults are those of the old jobs in processing/spark_streaming/, so an existing
environment needs no change. CHECKPOINT_ROOT and OUTPUT_ROOT are new: they redirect checkpoints and
outputs (default gs://<GCS_BUCKET>/checkpoints and gs://<GCS_BUCKET>), for example to local
scratch folders when a stream is tested against copies of the real checkpoints.
"""
import os
from dataclasses import dataclass
from typing import Dict, List, Mapping, Optional, Sequence


class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class KafkaConfig:
    bootstrap_servers: str
    starting_offsets: str


@dataclass(frozen=True)
class Topics:
    positions: str
    metadata: str
    positions_bronze: str
    metadata_bronze: str
    alerts: str


@dataclass(frozen=True)
class Rates:
    """maxOffsetsPerTrigger per stream (hot_alerts reads without a cap, as before)."""
    bronze_positions: int
    bronze_metadata: int
    silver_positions: int
    silver_metadata: int


@dataclass(frozen=True)
class Paths:
    bronze_positions: str
    bronze_metadata: str
    bronze_positions_rejected: str
    bronze_metadata_rejected: str
    silver_positions: str
    silver_metadata: str


@dataclass(frozen=True)
class Checkpoints:
    bronze_positions: str
    bronze_metadata: str
    silver_positions: str
    silver_metadata: str
    hot_alerts: str


@dataclass(frozen=True)
class Config:
    gcp_project_id: str
    gcs_bucket: str
    pipeline_version: str
    spark_master: str
    stop_marker_dir: str
    kafka: KafkaConfig
    topics: Topics
    rates: Rates
    paths: Paths
    checkpoints: Checkpoints


def load(env: Optional[Mapping[str, str]] = None) -> Config:
    env = os.environ if env is None else env

    def get(name, default=""):
        return env.get(name, default)

    bucket = get("GCS_BUCKET")
    output = get("OUTPUT_ROOT") or "gs://{}".format(bucket)
    checkpoints = get("CHECKPOINT_ROOT") or "gs://{}/checkpoints".format(bucket)
    return Config(
        gcp_project_id=get("GCP_PROJECT_ID"),
        gcs_bucket=bucket,
        pipeline_version=get("PIPELINE_VERSION", "dev"),
        spark_master=get("SPARK_MASTER", "local[*]"),
        stop_marker_dir=get("STOP_MARKER_DIR", "/opt/spark/run"),
        kafka=KafkaConfig(
            bootstrap_servers=get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
            starting_offsets=get("KAFKA_STARTING_OFFSETS", "earliest"),
        ),
        topics=Topics(
            positions=get("KAFKA_TOPIC_POSITIONS", "vessel-positions"),
            metadata=get("KAFKA_TOPIC_METADATA", "vessel-metadata"),
            positions_bronze=get("KAFKA_TOPIC_POSITIONS_BRONZE", "vessel-positions-bronze"),
            metadata_bronze=get("KAFKA_TOPIC_METADATA_BRONZE", "vessel-metadata-bronze"),
            alerts=get("KAFKA_TOPIC_ALERTS", "vessel-alerts"),
        ),
        rates=Rates(
            bronze_positions=int(get("BRONZE_MAX_OFFSETS_PER_TRIGGER", "4000")),
            bronze_metadata=int(get("BRONZE_METADATA_MAX_OFFSETS_PER_TRIGGER", "4000")),
            silver_positions=int(get("SILVER_MAX_OFFSETS_PER_TRIGGER", "4000")),
            silver_metadata=int(get("METADATA_MAX_OFFSETS_PER_TRIGGER", "4000")),
        ),
        paths=Paths(
            bronze_positions=output + "/bronze/vessel_positions",
            bronze_metadata=output + "/bronze/vessel_metadata",
            bronze_positions_rejected=output + "/bronze/vessel_positions_rejected",
            bronze_metadata_rejected=output + "/bronze/vessel_metadata_rejected",
            silver_positions=output + "/silver/vessel_positions",
            silver_metadata=output + "/silver/vessel_metadata",
        ),
        checkpoints=Checkpoints(
            bronze_positions=checkpoints + "/bronze_positions_kafka",
            bronze_metadata=checkpoints + "/bronze_metadata",
            silver_positions=checkpoints + "/silver_positions_v2",
            silver_metadata=checkpoints + "/silver_metadata_v2",
            hot_alerts=get("HOT_ALERTS_CHECKPOINT_DIR", "/opt/spark/checkpoints/hot_alerts_v2"),
        ),
    )


LAKE_MAINTENANCE = "lake_maintenance"

# Variables each stream (and the lake maintenance of run.py maintain/convert) needs, as the old jobs
# required them. GCS_BUCKET is not needed when both roots are overridden.
REQUIRED: Dict[str, Sequence[str]] = {
    "bronze_positions": ("GCS_BUCKET",),
    "bronze_metadata": ("GCS_BUCKET",),
    "silver_positions": ("GCP_PROJECT_ID", "GCS_BUCKET"),
    "silver_metadata": ("GCS_BUCKET",),
    "hot_alerts": (),
    LAKE_MAINTENANCE: ("GCS_BUCKET",),
}


def missing(streams: Sequence[str], env: Optional[Mapping[str, str]] = None) -> List[str]:
    """Every required variable that is unset for any of the streams, sorted, without repeats."""
    env = os.environ if env is None else env
    roots_overridden = bool(env.get("OUTPUT_ROOT")) and bool(env.get("CHECKPOINT_ROOT"))
    names = {name for stream in streams for name in REQUIRED[stream]}
    if roots_overridden:
        names.discard("GCS_BUCKET")
    return sorted(name for name in names if not env.get(name))


def validate(streams: Sequence[str], env: Optional[Mapping[str, str]] = None) -> None:
    """Raise one ConfigError that lists all missing variables at once."""
    absent = missing(streams, env)
    if absent:
        raise ConfigError("missing required environment variables: " + ", ".join(absent))
