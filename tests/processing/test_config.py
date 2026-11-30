import dataclasses

import pytest

from marineflow import config

BUCKET = {"GCS_BUCKET": "bucket", "GCP_PROJECT_ID": "project"}


def test_defaults_match_the_old_jobs():
    cfg = config.load(BUCKET)
    assert cfg.kafka.bootstrap_servers == "kafka:29092"
    assert cfg.kafka.starting_offsets == "earliest"
    assert cfg.pipeline_version == "dev"
    assert (cfg.topics.positions, cfg.topics.metadata, cfg.topics.positions_bronze, cfg.topics.metadata_bronze,
            cfg.topics.alerts) == ("vessel-positions", "vessel-metadata", "vessel-positions-bronze",
                                   "vessel-metadata-bronze", "vessel-alerts")
    assert dataclasses.astuple(cfg.rates) == (4000, 4000, 4000, 4000)
    assert cfg.paths.bronze_positions == "gs://bucket/bronze/vessel_positions"
    assert cfg.paths.silver_metadata == "gs://bucket/silver/vessel_metadata"


def test_rate_variables_keep_their_names():
    env = dict(BUCKET, BRONZE_MAX_OFFSETS_PER_TRIGGER="1", BRONZE_METADATA_MAX_OFFSETS_PER_TRIGGER="2",
               SILVER_MAX_OFFSETS_PER_TRIGGER="3", METADATA_MAX_OFFSETS_PER_TRIGGER="4")
    assert dataclasses.astuple(config.load(env).rates) == (1, 2, 3, 4)


def test_checkpoints_c1():
    cp = config.load(BUCKET).checkpoints
    assert cp.bronze_positions == "gs://bucket/checkpoints/bronze_positions_kafka"
    assert cp.bronze_metadata == "gs://bucket/checkpoints/bronze_metadata"
    assert cp.silver_positions == "gs://bucket/checkpoints/silver_positions_v2"
    assert cp.silver_metadata == "gs://bucket/checkpoints/silver_metadata_v2"
    assert cp.hot_alerts == "/opt/spark/checkpoints/hot_alerts_v2"


def test_rejected_paths():
    paths = config.load(BUCKET).paths
    assert paths.bronze_positions_rejected == "gs://bucket/bronze/vessel_positions_rejected"
    assert paths.bronze_metadata_rejected == "gs://bucket/bronze/vessel_metadata_rejected"


def test_roots_are_overridden_independently():
    cfg = config.load(dict(BUCKET, OUTPUT_ROOT="/tmp/out", CHECKPOINT_ROOT="/tmp/cp"))
    assert cfg.paths.silver_positions == "/tmp/out/silver/vessel_positions"
    assert cfg.checkpoints.silver_positions == "/tmp/cp/silver_positions_v2"
    only_cp = config.load(dict(BUCKET, CHECKPOINT_ROOT="/tmp/cp"))
    assert only_cp.paths.bronze_positions.startswith("gs://bucket/")


def test_config_is_frozen():
    with pytest.raises(dataclasses.FrozenInstanceError):
        config.load(BUCKET).gcs_bucket = "other"


def test_validate_lists_every_missing_variable_at_once():
    with pytest.raises(config.ConfigError) as error:
        config.validate(["silver_positions", "bronze_positions"], env={})
    assert str(error.value).endswith("GCP_PROJECT_ID, GCS_BUCKET")


def test_hot_alerts_needs_nothing():
    config.validate(["hot_alerts"], env={})


def test_bucket_not_needed_when_both_roots_are_overridden():
    assert config.missing(["bronze_positions"], env={"OUTPUT_ROOT": "/o", "CHECKPOINT_ROOT": "/c"}) == []
    assert config.missing(["bronze_positions"], env={"OUTPUT_ROOT": "/o"}) == ["GCS_BUCKET"]


def test_every_stream_has_requirements():
    from marineflow.streams import STREAMS
    assert set(config.REQUIRED) == set(STREAMS) | {config.LAKE_MAINTENANCE}
