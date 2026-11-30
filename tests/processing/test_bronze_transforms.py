"""Bronze transforms on real Spark: accepted rows keep the raw fields plus lineage, and rejects carry a reason."""
import json
from datetime import date

import pytest

from marineflow.transforms.bronze import metadata, positions
from marineflow.transforms.bronze.common import REJECT_REASON

pytestmark = pytest.mark.spark

VERSION, OUT = "test", "/tmp/bronze/vessel_positions"
LINEAGE_GENERATED = {"ingestion_timestamp", "_ingestion_date"}
POSITION_COLUMNS = [
    "Cog", "CommunicationState", "Latitude", "Longitude", "MessageID", "NavigationalStatus", "PositionAccuracy",
    "Raim", "RateOfTurn", "RepeatIndicator", "Sog", "Spare", "SpecialManoeuvreIndicator", "Timestamp", "TrueHeading",
    "UserID", "Valid", "MMSI", "MMSI_String", "ShipName", "time_utc", "_source_system", "ingestion_timestamp",
    "partition_date", "partition_hour", "_batch_id", "_pipeline_version", "_ingestion_date", "_source_file"]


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


def test_accepted_position_keeps_the_raw_fields_and_lineage(bronze_positions):
    _, (accepted, _) = bronze_positions
    assert accepted.columns == POSITION_COLUMNS
    [row] = accepted.drop(*LINEAGE_GENERATED, "time_utc").collect()
    assert {k: v for k, v in row.asDict().items() if v is not None} == {
        "Cog": 90.0, "Latitude": 41.3, "Longitude": 2.1, "NavigationalStatus": 0, "Sog": 12.5, "TrueHeading": 90,
        "UserID": 224000001, "Valid": True, "MMSI": "224000001", "MMSI_String": "224000001", "ShipName": "SHIP  ",
        "_source_system": "aisstream_live", "partition_date": date(2026, 9, 27), "partition_hour": 10,
        "_batch_id": "b1", "_pipeline_version": VERSION, "_source_file": OUT}


def test_every_rejected_position_carries_its_reason(bronze_positions):
    _, (accepted, rejected) = bronze_positions
    assert sorted(r[REJECT_REASON] for r in rejected.collect()) == sorted(set(POSITION_CASES) - {"ok"})
    assert rejected.columns == accepted.columns + [REJECT_REASON]


def test_rejects_always_have_a_partition_date(bronze_positions):
    _, (_, rejected) = bronze_positions
    assert rejected.filter("partition_date is null").count() == 0


def test_accepted_metadata_keep_the_raw_fields_and_lineage(spark):
    df = landing(spark, [static(), static(mmsi=None), static(message_type="PositionReport")], metadata.landing_schema())
    accepted, rejected = metadata.to_bronze(df, "b1", VERSION)
    assert accepted.columns == ["MMSI", "ShipName", "Type", "ImoNumber", "Callsign", "Name", "Destination",
                                "MaximumStaticDraught", "ingestion_timestamp", "_source_system", "_batch_id",
                                "_pipeline_version", "partition_date"]
    [row] = accepted.drop("ingestion_timestamp", "partition_date").collect()
    assert row.asDict() == {"MMSI": "224000001", "ShipName": "SHIP", "Type": 70, "ImoNumber": 9074729,
                            "Callsign": "EA1 ", "Name": "SHIP", "Destination": "BARCELONA",
                            "MaximumStaticDraught": 7.5, "_source_system": "aisstream_live", "_batch_id": "b1",
                            "_pipeline_version": VERSION}
    assert sorted(r[REJECT_REASON] for r in rejected.collect()) == ["missing_mmsi", "wrong_message_type"]
    assert rejected.columns == accepted.columns + [REJECT_REASON]
