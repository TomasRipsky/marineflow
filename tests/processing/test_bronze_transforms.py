"""Bronze transforms on real Spark: the old jobs' output is unchanged, and rejects carry a reason."""
import json

import pytest

from helpers import load_old_bronze_metadata, load_old_bronze_positions
from marineflow.transforms.bronze import metadata, positions
from marineflow.transforms.bronze.common import REJECT_REASON

pytestmark = pytest.mark.spark

VERSION, OUT = "test", "/tmp/bronze/vessel_positions"
LINEAGE_GENERATED = {"ingestion_timestamp", "_ingestion_date"}


def position(mmsi=224000001, lat=41.3, lon=2.1, time_utc="2026-09-27T10:00:00+00:00",
             message_type="PositionReport", sog=12.5):
    return json.dumps({
        "MessageType": message_type,
        "Message": {"PositionReport": {"Latitude": lat, "Longitude": lon, "Sog": sog, "Cog": 90.0,
                                       "TrueHeading": 90, "NavigationalStatus": 0, "UserID": mmsi, "Valid": True}},
        "MetaData": {"MMSI": mmsi, "MMSI_String": mmsi, "ShipName": "SHIP  ", "time_utc": time_utc,
                     "latitude": lat, "longitude": lon},
    })


def static(mmsi=224000001, message_type="ShipStaticData"):
    return json.dumps({
        "MessageType": message_type,
        "Message": {"ShipStaticData": {"UserID": mmsi, "Type": 70, "ImoNumber": 9074729, "Callsign": "EA1 ",
                                       "Name": "SHIP", "Destination": "BARCELONA", "MaximumStaticDraught": 7.5}},
        "MetaData": {"MMSI": mmsi, "ShipName": "SHIP"},
    })


def landing(spark, messages, schema):
    from pyspark.sql import functions as F
    raw = spark.createDataFrame([(m,) for m in messages], "value string")
    return raw.select(F.from_json("value", schema).alias("d")).select("d.*")


def rows(df, drop=()):
    return sorted(tuple(r) for r in df.drop(*drop).collect())


POSITION_CASES = {
    "ok": position(),
    "wrong_message_type": position(message_type="StandardClassBPositionReport"),
    "missing_mmsi": position(mmsi=None),
    "missing_position": position(lat=None),
    "position_not_available": position(lat=91.0),
    "position_out_of_range": position(lon=-200.0),
    "invalid_timestamp": position(time_utc="not a time"),
}


@pytest.fixture(scope="module")
def bronze_positions(spark):
    df = landing(spark, list(POSITION_CASES.values()), positions.landing_schema())
    return df, positions.to_bronze(df, "b1", VERSION, OUT)


def test_accepted_positions_equal_the_old_job(bronze_positions):
    df, (accepted, _) = bronze_positions
    old = load_old_bronze_positions(VERSION, OUT)
    expected = old["add_partition_and_lineage"](old["validate"](old["extract_fields"](df)), "b1")
    assert accepted.columns == expected.columns
    assert rows(accepted, LINEAGE_GENERATED) == rows(expected, LINEAGE_GENERATED)
    assert accepted.count() == 1


def test_every_rejected_position_carries_its_reason(bronze_positions):
    _, (accepted, rejected) = bronze_positions
    assert sorted(r[REJECT_REASON] for r in rejected.collect()) == sorted(set(POSITION_CASES) - {"ok"})
    assert rejected.columns == accepted.columns + [REJECT_REASON]


def test_rejects_always_have_a_partition_date(bronze_positions):
    _, (_, rejected) = bronze_positions
    assert rejected.filter("partition_date is null").count() == 0


def test_accepted_metadata_equal_the_old_job(spark):
    df = landing(spark, [static(), static(mmsi=None), static(message_type="PositionReport")], metadata.landing_schema())
    accepted, rejected = metadata.to_bronze(df, "b1", VERSION)
    old = load_old_bronze_metadata(VERSION)
    expected = old["add_lineage"](old["extract_fields"](df), "b1")
    assert accepted.columns == expected.columns
    assert rows(accepted, {"ingestion_timestamp"}) == rows(expected, {"ingestion_timestamp"})
    assert sorted(r[REJECT_REASON] for r in rejected.collect()) == ["missing_mmsi", "wrong_message_type"]
    assert rejected.columns == accepted.columns + [REJECT_REASON]
