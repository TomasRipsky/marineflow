"""Shared helpers for the test suite. The processing package (processing/marineflow/) is imported directly."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = ROOT / "transformation" / "dbt"
PROCESSING_DIR = ROOT / "processing"

if str(PROCESSING_DIR) not in sys.path:
    sys.path.append(str(PROCESSING_DIR))  # for `import marineflow`


class FakeState:
    """Stand-in for Spark's GroupState. Like the real one, it stores and returns a plain tuple
    in state-schema order (not an object with attributes); `fields` is that schema's field names."""

    def __init__(self, fields, has_timed_out=False):
        self.hasTimedOut = has_timed_out
        self.fields = fields
        self.exists, self.value, self.timeout_ms = False, None, None

    @property
    def get(self):
        return self.value

    def update(self, row):
        assert len(row) == len(self.fields), "state must match the state schema"
        self.exists, self.value = True, tuple(row)

    def setTimeoutDuration(self, ms):
        self.timeout_ms = ms

    def remove(self):
        self.exists, self.value = False, None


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
