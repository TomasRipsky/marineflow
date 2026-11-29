"""Silver positions on real Spark: one test per deliberate change, equality with the old job elsewhere."""
from datetime import datetime, timedelta

import pytest

from helpers import load_old_silver_positions
from marineflow.transforms.silver import positions

pytestmark = pytest.mark.spark

T0 = datetime(2026, 9, 27, 10, 0, 0)
# Columns the C2 changes touch, or that are generated per run.
CHANGED = {"flag_country", "heading_change_degrees", "speed_change_knots", "seconds_since_prev_ping", "dq_flags",
           "processing_timestamp", "_silver_batch_id", "partition_date"}

# (MMSI, lat, lon, Sog, Cog, TrueHeading, NavigationalStatus, seconds after T0)
PINGS = [
    ("224000001", 41.30, 2.10, 12.5, 90.0, 359, 0, 0),       # Barcelona port zone
    ("224000001", 41.31, 2.11, 14.0, 92.0, 1, 0, 60),        # heading 359 -> 1
    ("224000001", 41.31, 2.11, 14.0, 92.0, 1, 0, 60),        # duplicate (mmsi, time)
    ("366000002", 40.70, -74.0, 102.3, 360.0, 511, 5, 0),    # New York, every sentinel
    ("366000002", 40.71, -74.0, 8.0, 10.0, 180, 9, 120),     # reserved nav status
    ("412000003", 31.20, 121.50, 70.0, 0.0, 10, 1, 0),       # implausible SOG
    ("306000004", 0.0, 0.0, 0.0, 0.0, 0, 15, 0),             # null island, MID with no single flag
    ("22400005", 10.0, 10.0, 5.0, 5.0, 5, 0, 0),             # 8 digits
    ("100000006", 10.0, 10.0, 5.0, 5.0, 5, 0, 0),            # MID below 201
]


@pytest.fixture(scope="module")
def bronze(spark):
    data = []
    for i, (mmsi, lat, lon, sog, cog, heading, nav, seconds) in enumerate(PINGS):
        data.append({"MMSI": mmsi, "MMSI_String": mmsi, "ShipName": " SHIP ", "Latitude": lat, "Longitude": lon,
                     "Sog": sog, "Cog": cog, "TrueHeading": heading, "NavigationalStatus": nav,
                     "time_utc": T0 + timedelta(seconds=seconds),
                     "ingestion_timestamp": T0 + timedelta(seconds=seconds, milliseconds=i),
                     "_source_system": "aisstream_live", "_batch_id": "b1", "_pipeline_version": "test",
                     "_source_file": "/bronze"})
    return spark.createDataFrame(data, positions.bronze_schema())


@pytest.fixture(scope="module")
def silver(bronze):
    return {(r.mmsi, r.event_timestamp): r for r in positions.to_silver(bronze, "s1").collect()}


def row(silver, mmsi, seconds):
    return silver[(mmsi, T0 + timedelta(seconds=seconds))]


def test_heading_change_is_the_smallest_angle(silver):
    assert row(silver, "224000001", 60).heading_change_degrees == 2.0


def test_speed_change_knots_and_seconds_since_prev_ping(silver):
    second = row(silver, "224000001", 60)
    assert second.speed_change_knots == pytest.approx(1.5)
    assert second.seconds_since_prev_ping == 60
    first = row(silver, "224000001", 0)
    assert (first.speed_change_knots, first.heading_change_degrees, first.seconds_since_prev_ping) == (None, None, None)


def test_sentinels_become_null(silver):
    r = row(silver, "366000002", 0)
    assert (r.speed_over_ground, r.course_over_ground, r.heading) == (None, None, None)
    assert row(silver, "366000002", 120).navigational_status == "unknown_9"


@pytest.mark.parametrize("mmsi,flags", [
    ("224000001", []), ("412000003", ["implausible_sog"]), ("306000004", ["null_island", "unknown_flag"]),
    ("22400005", ["invalid_mmsi"]), ("100000006", ["invalid_mmsi"]),
])
def test_dq_flags(silver, mmsi, flags):
    assert row(silver, mmsi, 0).dq_flags == flags


def test_flag_country_from_the_full_table(silver):
    assert row(silver, "224000001", 0).flag_country == "ES"
    assert row(silver, "306000004", 0).flag_country is None
    assert row(silver, "22400005", 0).flag_country is None   # the old job gave ES to any "224..." prefix


def test_schema_and_types(bronze):
    out = positions.to_silver(bronze, "s1")
    types = dict(out.dtypes)
    assert types["dq_flags"] == "array<string>"
    assert types["seconds_since_prev_ping"] == "bigint"
    assert "speed_change_rate" not in types
    assert out.columns[-2:] == ["_silver_batch_id", "partition_date"]


def test_untouched_columns_equal_the_old_job(bronze):
    old = load_old_silver_positions()["transform_to_silver"](bronze)
    new = positions.to_silver(bronze, "s1")
    shared = [c for c in old.columns if c in new.columns and c not in CHANGED]
    assert set(old.columns) - set(new.columns) == {"speed_change_rate"}
    key = ["mmsi", "event_timestamp"]
    old_rows = old.select(*shared, old.speed_change_rate.alias("speed_change_knots")).orderBy(key).collect()
    new_rows = new.select(*shared, "speed_change_knots").orderBy(key).collect()
    assert old_rows == new_rows


def test_flag_country_equals_the_old_job_for_valid_mmsis(bronze):
    old = load_old_silver_positions()["transform_to_silver"](bronze)
    valid = ["224000001", "366000002", "412000003"]
    pick = lambda df: sorted(tuple(r) for r in df.where(df.mmsi.isin(valid)).select("mmsi", "flag_country").collect())
    assert pick(old) == pick(positions.to_silver(bronze, "s1"))
