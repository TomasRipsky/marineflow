"""The lake tables as the processing package writes them, as Terraform exposes them and as dbt reads them must agree.

Since the move to Delta Lake (design section 10, D4) BigQuery takes each table's schema from its
Delta log, so Terraform declares none: what has to hold is that

- the six Terraform tables are DELTA_LAKE BigLake tables over the six package paths, read through a
  Cloud resource connection whose service account can read the bucket;
- every column dbt declares or selects is written by the package, partition columns included, with a
  type BigQuery reads from Delta (no TIMESTAMP_NTZ).

The written schema is taken from the transforms themselves, run on empty DataFrames with real Spark.
"""
import re

import pytest
import yaml

import helpers
from helpers import DBT_DIR, ROOT

TF = (ROOT / "infra/terraform/modules/bigquery/main.tf").read_text()
SOURCES = yaml.safe_load((DBT_DIR / "models/staging/sources.yml").read_text())
STAGING = DBT_DIR / "models/staging"
TABLES = {"vessel_positions_raw": "bronze_positions", "vessel_metadata_raw": "bronze_metadata",
          "vessel_positions_rejected": "bronze_positions_rejected",
          "vessel_metadata_rejected": "bronze_metadata_rejected",
          "vessel_positions_clean": "silver_positions", "vessel_metadata": "silver_metadata"}
BIGQUERY_DELTA_TYPES = {"string", "double", "float", "int", "bigint", "boolean", "timestamp", "date", "array<string>"}


def lake_tables():
    block = TF.split("lake_tables = {", 1)[1]
    return dict(re.findall(r'\n    (\w+) = \{\s*dataset\s*=\s*[^\n]+\n\s*path\s*=\s*"([^"]+)"', block))


def resource(kind, name):
    block = TF.split('resource "{}" "{}"'.format(kind, name), 1)[1]
    return re.split(r'\n(?:resource|moved|locals) ', block, 1)[0]


class TestTerraform:
    def test_the_six_tables_are_the_package_paths(self):
        from marineflow import config
        paths = config.load({"OUTPUT_ROOT": "gs://lake", "CHECKPOINT_ROOT": "gs://cp"}).paths
        assert {t: "gs://lake/" + p for t, p in lake_tables().items()} == \
               {t: getattr(paths, field) for t, field in TABLES.items()}

    def test_tables_are_delta_lake_through_the_connection_without_a_schema(self):
        table = resource("google_bigquery_table", "lake")
        assert "for_each = local.lake_tables" in table
        assert 'source_format = "DELTA_LAKE"' in table
        assert "connection_id = google_bigquery_connection.lake.name" in table
        assert 'source_uris   = ["gs://${local.lake_bucket}/${each.value.path}"]' in table
        for gone in ("schema", "hive_partitioning_options", "partition_date=*", "PARQUET"):
            assert gone not in table

    def test_the_connection_service_account_can_read_the_bucket(self):
        assert "cloud_resource {}" in resource("google_bigquery_connection", "lake")
        iam = resource("google_storage_bucket_iam_member", "lake_reader")
        assert "bucket = local.lake_bucket" in iam
        assert 'role   = "roles/storage.objectViewer"' in iam
        assert "google_bigquery_connection.lake.cloud_resource[0].service_account_id" in iam

    def test_old_table_addresses_move_to_the_lake_map(self):
        for table in TABLES:
            assert 'from = google_bigquery_table.{}\n  to   = google_bigquery_table.lake["{}"]'.format(table, table) in TF


def dbt_columns():
    """Columns each source table must carry for dbt: declared in sources.yml or selected by staging."""
    wanted = {table: set() for table in TABLES}
    for source in SOURCES["sources"]:
        for table in source["tables"]:
            wanted[table["name"]] |= {column["name"] for column in table.get("columns", [])}
    for table in ("vessel_positions_raw", "vessel_positions_rejected", "vessel_metadata_rejected"):
        wanted[table].add("partition_date")  # dq_daily_metrics groups on it
    positions = (STAGING / "stg_vessel_positions.sql").read_text()
    wanted["vessel_positions_clean"] |= set(re.findall(r"\bp\.(\w+)", positions))
    metadata = (STAGING / "stg_vessel_metadata.sql").read_text()
    final_select = metadata.rsplit("select", 1)[1].split("from ranked", 1)[0]
    computed = set(re.findall(r"\)\s+as\s+(\w+)", metadata))
    selected = {re.match(r"\s*(\w+)", item).group(1) for item in final_select.split(",")}
    wanted["vessel_metadata"] |= selected - computed
    return wanted


@pytest.fixture(scope="module")
def written():
    from marineflow.transforms.bronze import metadata as bronze_metadata
    from marineflow.transforms.bronze import positions as bronze_positions
    from marineflow.transforms.silver import metadata as silver_metadata
    from marineflow.transforms.silver import positions as silver_positions

    spark = helpers.local_spark()

    def empty(schema):
        return spark.createDataFrame([], schema)

    positions_ok, positions_rejected = bronze_positions.to_bronze(empty(bronze_positions.landing_schema()), "b", "v", "p")
    metadata_ok, metadata_rejected = bronze_metadata.to_bronze(empty(bronze_metadata.landing_schema()), "b", "v")
    frames = {
        "vessel_positions_raw": positions_ok, "vessel_positions_rejected": positions_rejected,
        "vessel_metadata_raw": metadata_ok, "vessel_metadata_rejected": metadata_rejected,
        "vessel_positions_clean": silver_positions.to_silver(empty(silver_positions.bronze_schema()), "s"),
        "vessel_metadata": silver_metadata.to_silver(empty(silver_metadata.bronze_schema()), "s"),
    }
    return {table: dict(df.dtypes) for table, df in frames.items()}


@pytest.mark.spark
@pytest.mark.parametrize("table", sorted(TABLES))
def test_dbt_reads_only_columns_the_package_writes(written, table):
    assert dbt_columns()[table] <= set(written[table])


@pytest.mark.spark
@pytest.mark.parametrize("table", sorted(TABLES))
def test_every_written_type_is_readable_by_bigquery(written, table):
    assert set(written[table].values()) <= BIGQUERY_DELTA_TYPES
    assert written[table]["partition_date"] == "date"
