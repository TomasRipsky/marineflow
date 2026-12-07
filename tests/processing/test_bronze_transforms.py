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
    "UserID", "Valid", "MMSI", "MMSI_String", "ShipName", "time_utc", "MessageType", "_source_system", "ingestion_timestamp",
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
        "MetaData": {"MMSI": mmsi, "ShipName": "SHIP", "time_utc": "2026-09-27T10:00:00+00:00"},
    })


def class_b_static(part_b, mmsi=338000001):
    """A StaticDataReport as aisstream.io sends it: both parts present, the one not sent zero-filled."""
    return json.dumps({
        "MessageType": "StaticDataReport",
        "Message": {"StaticDataReport": {
            "UserID": mmsi, "PartNumber": part_b, "Valid": True,
            "ReportA": {"Valid": not part_b, "Name": "" if part_b else "SEA BREEZE"},
            "ReportB": {"Valid": part_b, "ShipType": 37 if part_b else 0, "CallSign": "WDA1" if part_b else "",
                        "VendorIDName": "", "Dimension": {"A": 5, "B": 5, "C": 2, "D": 2}}}},
        "MetaData": {"MMSI": mmsi, "ShipName": "", "time_utc": "2026-09-27T10:0{}:00+00:00".format(1 if part_b else 0)},
    })


def class_b_position(kind, mmsi=338000001):
    body = {"Latitude": 40.1, "Longitude": -74.0, "Sog": 6.2, "Cog": 180.0, "TrueHeading": 511, "UserID": mmsi,
            "Valid": True, "Timestamp": 30, "ClassBUnit": True}
    if kind == "StandardClassBPositionReport":
        body["CommunicationState"] = 393222
    else:
        body.update({"Name": "SEA BREEZE", "Type": 37})
    return json.dumps({"MessageType": kind, "Message": {kind: body},
                       "MetaData": {"MMSI": mmsi, "MMSI_String": mmsi, "ShipName": "SEA BREEZE",
                                    "time_utc": "2026-09-27T11:00:00+00:00", "latitude": 40.1, "longitude": -74.0}})


def landing(spark, messages, schema):
    from pyspark.sql import functions as F
    raw = spark.createDataFrame([(m,) for m in messages], "value string")
    return raw.select(F.from_json("value", schema).alias("d")).select("d.*")


POSITION_CASES = {
    "ok": position(),
    "wrong_message_type": position(message_type="BaseStationReport"),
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
        "MessageType": "PositionReport",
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
                                "MaximumStaticDraught", "MessageType", "PartNumber", "time_utc", "ingestion_timestamp", "_source_system", "_batch_id",
                                "_pipeline_version", "partition_date"]
    [row] = accepted.drop("ingestion_timestamp", "partition_date", "time_utc").collect()
    assert row.asDict() == {"MMSI": "224000001", "ShipName": "SHIP", "Type": 70, "ImoNumber": 9074729,
                            "Callsign": "EA1 ", "Name": "SHIP", "Destination": "BARCELONA",
                            "MaximumStaticDraught": 7.5, "MessageType": "ShipStaticData", "PartNumber": None,
                            "_source_system": "aisstream_live", "_batch_id": "b1", "_pipeline_version": VERSION}
    assert sorted(r[REJECT_REASON] for r in rejected.collect()) == ["missing_mmsi", "wrong_message_type"]
    assert rejected.columns == accepted.columns + [REJECT_REASON]


def test_class_b_static_parts_fill_name_or_type_and_callsign_never_the_zero_filled_part(spark):
    from datetime import datetime, timezone

    df = landing(spark, [class_b_static(False), class_b_static(True)], metadata.landing_schema())
    accepted, rejected = metadata.to_bronze(df, "b1", VERSION)
    assert rejected.count() == 0
    rows = {r.PartNumber: r for r in accepted.collect()}
    assert (rows[False].Name, rows[False].Type, rows[False].Callsign) == ("SEA BREEZE", None, None)
    assert (rows[True].Name, rows[True].Type, rows[True].Callsign) == (None, 37, "WDA1")
    assert {r.MessageType for r in rows.values()} == {"StaticDataReport"}
    epochs = sorted(r[0] for r in accepted.selectExpr("unix_timestamp(time_utc)").collect())
    assert epochs == [datetime(2026, 9, 27, 10, m, tzinfo=timezone.utc).timestamp() for m in (0, 1)]


@pytest.mark.parametrize("kind", positions.CLASS_B_MESSAGE_TYPES)
def test_class_b_positions_are_accepted_with_their_message_type(spark, kind):
    df = landing(spark, [class_b_position(kind)], positions.landing_schema())
    accepted, rejected = positions.to_bronze(df, "b1", VERSION, OUT)
    assert rejected.count() == 0
    [row] = accepted.collect()
    assert (row.MessageType, row.MMSI, row.Latitude, row.Sog, row.TrueHeading, row.NavigationalStatus) == \
           (kind, "338000001", 40.1, 6.2, 511, None)
    assert row.CommunicationState == (393222 if kind == "StandardClassBPositionReport" else None)
