"""Silver metadata on real Spark: IMO, draught, dq_flags and the cleaned name, type, callsign and destination."""
import random

import pytest

from marineflow.reference.ais import is_valid_imo
from marineflow.reference.vessel_types import VESSEL_TYPES
from marineflow.transforms.silver import metadata

pytestmark = pytest.mark.spark

# (MMSI, Type, ImoNumber, MaximumStaticDraught, Destination)
VESSELS = [
    ("224000001", 70, 9074729, 7.5, " barcelona "),   # valid IMO
    ("224000002", 80, 0, 0.0, "N/A"),                 # IMO and draught not available
    ("224000003", 30, 9074728, 25.5, None),           # bad check digit, draught at the field maximum
    ("224000004", 1, 123, 3.0, "tbd"),                # too short, reserved type code
    ("224000005", None, None, None, "ROTTERDAM"),
]


@pytest.fixture(scope="module")
def bronze(spark):
    rows = [{"MMSI": mmsi, "ShipName": " NAME ", "Type": t, "ImoNumber": imo, "Callsign": " EA1 ", "Name": "N",
             "Destination": dest, "MaximumStaticDraught": draught}
            for mmsi, t, imo, draught, dest in VESSELS]
    return spark.createDataFrame(rows, metadata.bronze_schema())


@pytest.fixture(scope="module")
def silver(bronze):
    return {r.mmsi: r for r in metadata.to_silver(bronze, "s1").collect()}


def test_valid_imo_is_kept(silver):
    assert silver["224000001"].imo_number == "9074729"
    assert silver["224000001"].dq_flags == []


def test_imo_zero_is_null_and_not_flagged(silver):
    assert silver["224000002"].imo_number is None
    assert silver["224000002"].dq_flags == []


def test_draught_zero_is_null(silver):
    assert silver["224000002"].draught is None
    assert silver["224000001"].draught == pytest.approx(7.5)


def test_invalid_imo_is_null_and_flagged(silver):
    for mmsi in ("224000003", "224000004"):
        assert silver[mmsi].imo_number is None
        assert "invalid_imo" in silver[mmsi].dq_flags


def test_draught_at_the_field_maximum_is_flagged_not_dropped(silver):
    assert silver["224000003"].draught == pytest.approx(25.5)
    assert silver["224000003"].dq_flags == ["invalid_imo", "draught_out_of_range"]


def test_imo_column_check_agrees_with_the_python_one(spark):
    from pyspark.sql import functions as F
    rng = random.Random(7)
    numbers = [0, 1, 123, 1000000, 9999999, 10000000] + [rng.randrange(1000000, 10000000) for _ in range(300)]
    df = spark.createDataFrame([(n,) for n in numbers], "imo int")
    got = {r.imo: r.ok for r in df.select("imo", metadata.valid_imo(F.col("imo")).alias("ok")).collect()}
    assert got == {n: is_valid_imo(n) for n in numbers}
    assert any(got.values())


def test_name_type_callsign_and_destination_are_cleaned(silver):
    got = {mmsi: (r.vessel_name, r.vessel_type_normalized, r.callsign, r.destination_clean, r.source_system)
           for mmsi, r in silver.items()}
    assert got == {
        "224000001": ("NAME", "cargo", "EA1", "BARCELONA", "aisstream_live"),
        "224000002": ("NAME", "tanker", "EA1", None, "aisstream_live"),
        "224000003": ("NAME", "fishing", "EA1", None, "aisstream_live"),
        "224000004": ("NAME", "other", "EA1", None, "aisstream_live"),
        "224000005": ("NAME", None, "EA1", "ROTTERDAM", "aisstream_live"),
    }
    assert {r.vessel_type_normalized for r in silver.values()} <= set(VESSEL_TYPES.values()) | {None}


def test_message_time_and_type_are_carried_and_empty_class_b_text_is_null(spark):
    from datetime import datetime

    rows = [{"MMSI": "338000001", "ShipName": "", "Name": "  ", "Type": 37, "Callsign": "",
             "MessageType": "StaticDataReport", "PartNumber": True, "time_utc": datetime(2026, 9, 27, 10, 1)}]
    [row] = metadata.to_silver(spark.createDataFrame(rows, metadata.bronze_schema()), "s1").collect()
    assert (row.vessel_name, row.callsign, row.vessel_type_normalized) == (None, None, "sailing_or_pleasure")
    assert (row.event_timestamp, row.message_type) == (datetime(2026, 9, 27, 10, 1), "StaticDataReport")
