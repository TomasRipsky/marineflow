"""Tests of the processing package, which they import directly (tests/helpers.py puts processing/ on sys.path).

`spark` is one local SparkSession for the whole run.
"""
import sys
from pathlib import Path

import pytest

TESTS = Path(__file__).resolve().parents[1]
if str(TESTS) not in sys.path:
    sys.path.insert(0, str(TESTS))

import helpers  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    session = helpers.local_spark()
    yield session
    session.stop()
