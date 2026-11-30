"""Silver positions on real Spark: renames, enrichment, sentinels, deltas and dq_flags."""
from datetime import datetime, timedelta

import pytest

from marineflow.transforms.silver import positions

pytestmark = pytest.mark.spark

T0 = datetime(2026, 9, 27, 10, 0, 0)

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
    assert row(silver, "22400005", 0).flag_country is None   # an invalid MMSI has no flag, whatever its prefix


def test_schema_and_types(bronze):
    out = positions.to_silver(bronze, "s1")
    types = dict(out.dtypes)
    assert types["dq_flags"] == "array<string>"
    assert types["seconds_since_prev_ping"] == "bigint"
    assert out.columns[-2:] == ["_silver_batch_id", "partition_date"]


# (MMSI, seconds after T0): ocean_region, port_name, port_country, is_in_port_zone, distance_to_port_km,
# navigational_status
ENRICHMENT = {
    ("224000001", 0): ("mediterranean", "Barcelona", "ES", True, 0.0, "under_way_engine"),
    ("224000001", 60): ("mediterranean", "Barcelona", "ES", True, 1.5698, "under_way_engine"),
    ("366000002", 0): ("atlantic_ocean", "New York", "US", True, 0.0, "moored"),
    ("366000002", 120): ("atlantic_ocean", "New York", "US", True, 1.11, "unknown_9"),
    ("412000003", 0): ("pacific_west", "Shanghai", "CN", True, 0.0, "at_anchor"),
    ("306000004", 0): ("atlantic_ocean", None, None, False, None, "undefined"),
    ("22400005", 0): ("atlantic_ocean", None, None, False, None, "under_way_engine"),
    ("100000006", 0): ("atlantic_ocean", None, None, False, None, "under_way_engine"),
}


def test_duplicates_are_dropped_and_every_vessel_kept(silver):
    assert sorted(silver) == sorted((m, T0 + timedelta(seconds=s)) for m, s in ENRICHMENT)


@pytest.mark.parametrize("key,expected", ENRICHMENT.items(), ids=lambda v: str(v))
def test_geography_and_nav_status(silver, key, expected):
    r = row(silver, *key)
    got = (r.ocean_region, r.port_name, r.port_country, r.is_in_port_zone, r.distance_to_port_km,
           r.navigational_status)
    assert got[:4] + got[5:] == expected[:4] + expected[5:]
    assert got[4] == (None if expected[4] is None else pytest.approx(expected[4], abs=1e-3))


def test_raw_values_and_lineage_are_carried(silver):
    r = row(silver, "224000001", 60)
    assert (r.vessel_name, r.latitude, r.longitude, r.speed_over_ground, r.course_over_ground, r.heading) == \
        ("SHIP", 41.31, 2.11, 14.0, 92.0, 1)
    assert (r._source_system, r._source_file, r._bronze_batch_id, r._pipeline_version) == \
        ("aisstream_live", "/bronze", "b1", "test")


def test_speed_change_is_null_after_an_unknown_sog(silver):
    assert row(silver, "366000002", 120).speed_change_knots is None


def test_flag_country_of_valid_mmsis(silver):
    assert [row(silver, m, 0).flag_country for m in ("224000001", "366000002", "412000003")] == ["ES", "US", "CN"]
