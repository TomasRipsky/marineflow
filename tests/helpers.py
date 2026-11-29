"""Shared helpers for the test suite.

The old Spark job modules (processing/spark_streaming/) call load_dotenv() at import time and need
PySpark, so the tests never import them. Constants and functions are pulled out of the source
with ast instead. The new package (processing/marineflow/) is imported directly.
"""
import ast
import math
import re
import sys
from collections import namedtuple
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
SPARK_DIR = ROOT / "processing" / "spark_streaming"
DBT_DIR = ROOT / "transformation" / "dbt"

if str(SPARK_DIR) not in sys.path:
    sys.path.insert(0, str(SPARK_DIR))  # for `import reference_data`


def _top_level(path):
    return ast.parse(Path(path).read_text()).body


def const(path, name):
    """Evaluate a top-level `NAME = <literal expression>` without importing the module."""
    for node in _top_level(path):
        if isinstance(node, ast.Assign) and node.targets[0].id == name:
            return eval(compile(ast.Expression(node.value), name, "eval"))
    raise KeyError(f"{name} not found in {path}")


def load_parts(path, names, **namespace):
    """Namespace with the top-level functions and assignments called `names` of an old job,
    executed over `namespace` (the globals they need)."""
    for node in _top_level(path):
        name = node.name if isinstance(node, ast.FunctionDef) else (
            node.targets[0].id if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name) else None)
        if name in names:
            exec(compile(ast.Module([node], []), str(path), "exec"), namespace)
    return namespace


def defines(path, name):
    return any(isinstance(n, ast.Assign) and n.targets[0].id == name for n in _top_level(path))


# --- hot path ---------------------------------------------------------------
OUTPUT_FIELDS = ["mmsi", "alert_type", "severity", "description", "latitude", "longitude", "detected_at"]


def load_hot_alerts():
    """Namespace with the hot path constants and functions (haversine_nm, clean_sog, process_vessel)."""
    functions = {"haversine_nm", "clean_sog", "process_vessel"}
    constants = {"MAX_SPEED_KNOTS", "SPEED_CHANGE_SPOOFING_THRESHOLD", "SPEED_CHANGE_ACCEL_THRESHOLD",
                 "GAP_TIMEOUT_MINUTES", "SOG_NOT_AVAILABLE", "VesselState"}
    return load_parts(
        SPARK_DIR / "hot_alerts.py", functions | constants,
        math=math, namedtuple=namedtuple, timedelta=timedelta,
        get_output_schema=lambda: SimpleNamespace(fields=[SimpleNamespace(name=n) for n in OUTPUT_FIELDS]),
    )


def state_schema_fields():
    """Field names of get_state_schema(), in order, read from the source."""
    source = (SPARK_DIR / "hot_alerts.py").read_text()
    body = source.split("def get_state_schema():", 1)[1].split("def get_output_schema", 1)[0]
    return re.findall(r'StructField\("(\w+)"', body)


class FakeState:
    """Stand-in for Spark's GroupState. Like the real one, it stores and returns a plain tuple
    in state-schema order (not an object with attributes)."""

    def __init__(self, has_timed_out=False, fields=None):
        self.hasTimedOut = has_timed_out
        self.fields = fields
        self.exists, self.value, self.timeout_ms = False, None, None

    @property
    def get(self):
        return self.value

    def update(self, row):
        assert len(row) == len(self.fields or state_schema_fields()), "state must match the state schema"
        self.exists, self.value = True, tuple(row)

    def setTimeoutDuration(self, ms):
        self.timeout_ms = ms

    def remove(self):
        self.exists, self.value = False, None


# --- new package --------------------------------------------------------------
PROCESSING_DIR = ROOT / "processing"
if str(PROCESSING_DIR) not in sys.path:
    sys.path.append(str(PROCESSING_DIR))  # for `import marineflow`


def local_spark():
    """A small local SparkSession with the package's Delta confs (needs Java, pyspark and delta-spark;
    the Delta jar is fetched once from Maven into the Ivy cache). Workers run this interpreter."""
    import os

    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    from marineflow.spark import DELTA_CONF
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (SparkSession.builder.master("local[2]").appName("marineflow-tests")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2"))
    for key, value in DELTA_CONF.items():
        builder = builder.config(key, value)
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    return session


# --- old jobs' Spark functions, for the equality tests of the new package ----
def load_old_bronze_positions(pipeline_version, output_dir):
    return load_parts(SPARK_DIR / "bronze_positions.py", {"extract_fields", "validate", "add_partition_and_lineage"},
                      PIPELINE_VERSION=pipeline_version, BRONZE_OUTPUT_DIR=output_dir)


def load_old_bronze_metadata(pipeline_version):
    return load_parts(SPARK_DIR / "bronze_metadata.py", {"extract_fields", "add_lineage"},
                      PIPELINE_VERSION=pipeline_version)


def load_old_silver_positions():
    from reference_data import MID_MAP
    names = {"AIS_SOG_NOT_AVAILABLE", "AIS_COG_NOT_AVAILABLE", "NAV_STATUS_MAP", "OCEAN_REGIONS", "MAJOR_PORTS",
             "rename_bronze_fields", "deduplicate", "enrich_geospatial", "calculate_movement_deltas",
             "transform_to_silver"}
    return load_parts(SPARK_DIR / "silver_positions.py", names, MID_MAP=MID_MAP)


def load_old_silver_metadata():
    from reference_data import MID_MAP
    return load_parts(SPARK_DIR / "silver_metadata.py", {"VESSEL_TYPE_MAP", "DESTINATION_JUNK", "decode_and_transform"},
                      MID_MAP=MID_MAP)
