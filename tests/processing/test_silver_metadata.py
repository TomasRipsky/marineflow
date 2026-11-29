"""Silver metadata on real Spark: IMO, draught and dq_flags changes; equality with the old job elsewhere."""
import random

import pytest

from helpers import load_old_silver_metadata
from marineflow.reference.ais import is_valid_imo
from marineflow.reference.vessel_types import VESSEL_TYPES
from marineflow.transforms.silver import metadata

pytestmark = pytest.mark.spark

CHANGED = {"imo_number", "draught", "flag_country", "dq_flags", "processing_timestamp", "_silver_batch_id",
           "partition_date"}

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


def test_untouched_columns_equal_the_old_job(bronze):
    old = load_old_silver_metadata()["decode_and_transform"](bronze)
    new = metadata.to_silver(bronze, "s1")
    shared = [c for c in old.columns if c not in CHANGED]
    assert set(old.columns) - set(new.columns) == set()
    assert old.select(*shared).orderBy("mmsi").collect() == new.select(*shared).orderBy("mmsi").collect()
    assert {r.vessel_type_normalized for r in new.collect()} <= set(VESSEL_TYPES.values()) | {None}
