"""The BigQuery external tables (Terraform) must describe exactly what the processing package writes to GCS.

A column the package writes but Terraform lacks is invisible in BigQuery; a column Terraform declares
but the package never writes is always null; a wrong type fails the query. The written schema is
taken from the transforms themselves, run on empty DataFrames with real Spark.

The Hive partition columns are declared too: BigQuery adds them to the table-level schema, the
Terraform provider sends that schema on every update, and the API rejects it unless the external
schema declares the same columns (terraform apply failed with 'schemas must be the same').
"""
import re

import pytest

import helpers
from helpers import ROOT

pytestmark = pytest.mark.spark

TF = (ROOT / "infra/terraform/modules/bigquery/main.tf").read_text()

# Spark type -> (BigQuery type, mode) as an external Parquet table with list inference reads it.
BQ_TYPES = {"string": ("STRING", "NULLABLE"), "double": ("FLOAT64", "NULLABLE"), "float": ("FLOAT64", "NULLABLE"),
            "int": ("INTEGER", "NULLABLE"), "bigint": ("INTEGER", "NULLABLE"), "boolean": ("BOOLEAN", "NULLABLE"),
            "timestamp": ("TIMESTAMP", "NULLABLE"), "date": ("DATE", "NULLABLE"),
            "array<string>": ("STRING", "REPEATED")}
HIVE_TYPES = {"partition_date": "DATE", "partition_hour": "INTEGER"}


def table_block(table):
    block = TF.split('resource "google_bigquery_table" "{}"'.format(table), 1)[1]
    return re.split(r'\nresource "', block, 1)[0]


def terraform_schema(table):
    fields = re.findall(r'\{\s*name\s*=\s*"(\w+)",\s*type\s*=\s*"(\w+)",\s*mode\s*=\s*"(\w+)"', table_block(table))
    return {name: (bq_type, mode) for name, bq_type, mode in fields}


def written_schema(df, partition_cols):
    """What the Parquet files carry, plus the Hive columns BigQuery derives from the paths."""
    schema = {name: BQ_TYPES[spark_type] for name, spark_type in df.dtypes if name not in partition_cols}
    schema.update({name: (HIVE_TYPES[name], "NULLABLE") for name in partition_cols})
    return schema


def empty(spark, schema):
    return spark.createDataFrame([], schema)


@pytest.fixture(scope="module")
def outputs():
    from marineflow.transforms.bronze import metadata as bronze_metadata
    from marineflow.transforms.bronze import positions as bronze_positions
    from marineflow.transforms.silver import metadata as silver_metadata
    from marineflow.transforms.silver import positions as silver_positions

    spark = helpers.local_spark()
    positions_ok, positions_rejected = bronze_positions.to_bronze(
        empty(spark, bronze_positions.landing_schema()), "b", "v", "path")
    metadata_ok, metadata_rejected = bronze_metadata.to_bronze(empty(spark, bronze_metadata.landing_schema()), "b", "v")
    return {
        "vessel_positions_raw": written_schema(positions_ok, bronze_positions.PARTITION_COLS),
        "vessel_positions_rejected": written_schema(positions_rejected, bronze_positions.REJECT_PARTITION_COLS),
        "vessel_metadata_raw": written_schema(metadata_ok, bronze_metadata.PARTITION_COLS),
        "vessel_metadata_rejected": written_schema(metadata_rejected, bronze_metadata.PARTITION_COLS),
        "vessel_positions_clean": written_schema(
            silver_positions.to_silver(empty(spark, silver_positions.bronze_schema()), "s"),
            silver_positions.PARTITION_COLS),
        "vessel_metadata": written_schema(
            silver_metadata.to_silver(empty(spark, silver_metadata.bronze_schema()), "s"),
            silver_metadata.PARTITION_COLS),
    }


@pytest.mark.parametrize("table", ["vessel_positions_raw", "vessel_positions_rejected", "vessel_metadata_raw",
                                   "vessel_metadata_rejected", "vessel_positions_clean", "vessel_metadata"])
def test_terraform_matches_what_the_package_writes(outputs, table):
    assert terraform_schema(table) == outputs[table]


def test_rejected_tables_read_only_partition_folders():
    for table, folder in (("vessel_positions_rejected", "bronze/vessel_positions_rejected"),
                          ("vessel_metadata_rejected", "bronze/vessel_metadata_rejected")):
        assert '/{}/partition_date=*"]'.format(folder) in table_block(table)
