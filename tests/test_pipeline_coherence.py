"""Cross-file wiring checks: the kind of drift that has already caused bugs here."""
import re
import unittest

import yaml

from helpers import DBT_DIR, PROCESSING_DIR, ROOT

MARTS = DBT_DIR / "models/marts"

COMPOSE = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
ENV_EXAMPLE = (ROOT / ".env.example").read_text()
CONFIG = (PROCESSING_DIR / "marineflow" / "config.py").read_text()


class DagTest(unittest.TestCase):
    def setUp(self):
        self.dag = (ROOT / "orchestration/dags/marineflow_pipeline.py").read_text()

    def test_every_model_is_run_by_the_dag(self):
        """vessel_erratic_course once had schema tests but was never built by the DAG."""
        gold = {p.stem for p in (DBT_DIR / "models").rglob("*.sql")}
        selected = set()
        for selection in re.findall(r'run --select ([a-z_ ]+)"', self.dag):
            selected |= set(selection.split())
        self.assertEqual(gold - selected, set())

    def test_every_dbt_model_selected_by_the_dag_exists(self):
        models = {p.stem for p in (DBT_DIR / "models").rglob("*.sql")}
        for selection in re.findall(r'run --select ([a-z_ ]+)"', self.dag):
            for model in selection.split():
                with self.subTest(model=model):
                    self.assertIn(model, models)

    def test_dag_holds_no_spark_and_never_overwrites_silver(self):
        """The Airflow image has no Spark, and the compaction that used to live here read a partition
        and overwrote it (deleting the data). Compaction is the lake-maintenance service (Delta OPTIMIZE)."""
        self.assertNotIn("pyspark", self.dag)
        self.assertNotIn('mode("overwrite")', self.dag)
        self.assertNotIn("PythonOperator", self.dag.replace("ShortCircuitOperator", ""))

    def test_staging_view_is_rebuilt_before_any_gold_model(self):
        """dbt does not rebuild a view that is only referenced: the DAG once ran gold models against a stale
        stg_vessel_positions (still selecting a renamed Silver column) and every one of them failed."""
        self.assertIn('DBT_CMD.format("run --select stg_vessel_metadata stg_vessel_positions")', self.dag)
        self.assertIn("check_silver >> dbt_staging >> dbt_intermediate >> [dbt_batch, dbt_dark, dbt_speed, dbt_loitering]",
                      self.dag)

    def test_intermediate_tables_are_built_before_the_marts(self):
        selected = re.search(r'DBT_CMD\.format\("run --select (int_[^"]+)"\)', self.dag).group(1).split()
        models = sorted(f.stem for f in (DBT_DIR / "models" / "intermediate").glob("*.sql"))
        self.assertEqual(sorted(selected), models)

    def test_erratic_course_waits_for_the_activity_summary(self):
        self.assertIn("dbt_batch >> dbt_erratic", self.dag)
        self.assertIn("[dbt_batch, dbt_dark, dbt_speed, dbt_loitering] >> dbt_risk", self.dag)
        self.assertIn("[dbt_erratic, dbt_risk] >> dbt_test", self.dag)

    def test_source_freshness_never_blocks_the_gold_run(self):
        self.assertIn('DBT_CMD.format("source freshness")', self.dag)
        self.assertIn("check_silver >> dbt_freshness\n", self.dag)
        self.assertNotRegex(self.dag, r"dbt_freshness\s*>>")


class DbtModelsTest(unittest.TestCase):
    def test_the_removed_sts_flag_stays_removed(self):
        """potential_sts_transfer could never be true (distance_to_port_km is null outside the 15 port
        boxes). Do not re-add it without a real port catalogue."""
        for path in (DBT_DIR / "models").rglob("*"):
            if path.suffix in {".sql", ".yml"}:
                text = path.read_text()
                for name in ("potential_sts_transfer", "sts_signals", "avg_distance_to_port_km"):
                    with self.subTest(file=path.name, name=name):
                        self.assertNotIn(name, text)

    def test_loitering_carries_no_always_null_port_columns(self):
        """vessel_loitering only looks outside ports, where int_position_steps leaves the port columns null."""
        sql = (MARTS / "vessel_loitering.sql").read_text()
        code = "\n".join(line.split("--")[0] for line in sql.splitlines())   # ignore comments
        for column in ("port_name", "port_country", "distance_to_port_km"):
            with self.subTest(column=column):
                self.assertNotIn(column, code)

    def test_incremental_marts_with_contracts_append_new_columns(self):
        """An enforced contract on an incremental model only allows append_new_columns or fail (dbt refuses to
        parse otherwise). Removing a column from a mart therefore needs a --full-refresh of that mart."""
        project = yaml.safe_load((DBT_DIR / "dbt_project.yml").read_text())
        marts = project["models"]["marineflow"]["marts"]
        self.assertTrue(marts["+contract"]["enforced"])
        self.assertEqual(marts["+on_schema_change"], "append_new_columns")

    def test_risk_score_weights_come_from_vars_and_count_only_vessel_behaviour(self):
        sql = (MARTS / "vessel_risk_score.sql").read_text()
        weights = yaml.safe_load((DBT_DIR / "dbt_project.yml").read_text())["vars"]["risk_weights"]
        for name in weights:
            with self.subTest(weight=name):
                self.assertIn(f"w.{name}", sql)
        self.assertIn("anomaly_type in ('SPEED_MISMATCH', 'OVER_TYPE_LIMIT', 'SUDDEN_SPEED_CHANGE')", sql)
        self.assertNotIn("POSITION_JUMP", sql)
        self.assertNotIn("SOG_GLITCH", sql)
        self.assertIn("least(risk_points, 100)", sql)

    def test_detector_thresholds_are_dbt_vars(self):
        """Contract C3: thresholds live in dbt_project.yml vars (shared with the hot path), not in the SQL."""
        names = ("min_ping_interval_seconds", "min_jump_distance_m", "position_jump_knots", "ais_gap_minutes",
                 "loiter_min_sog", "loiter_max_sog", "loiter_min_minutes", "loiter_session_break_minutes",
                 "sudden_speed_change_knots")
        variables = yaml.safe_load((DBT_DIR / "dbt_project.yml").read_text())["vars"]
        used = "".join(p.read_text() for p in (DBT_DIR / "models").rglob("*.sql"))
        for name in names:
            with self.subTest(var=name):
                self.assertIn(name, variables)
                self.assertIn(f"var('{name}')", used)

    def test_silver_reads_prune_on_partition_date(self):
        """External hive tables only prune on the partition column: a Silver read without it is a full scan."""
        staging = (DBT_DIR / "models/staging/stg_vessel_positions.sql").read_text()
        self.assertIn("partition by partition_date,", staging)   # lets a reader's filter reach the external table
        for path in list((DBT_DIR / "models").rglob("*.sql")) + list((DBT_DIR / "tests").glob("*.sql")):
            text = path.read_text()
            if path.stem == "stg_vessel_positions":
                continue
            if any(read in text for read in ("source('silver'", "source('bronze'", "ref('stg_vessel_positions')")):
                with self.subTest(file=path.name):
                    self.assertIn("partition_date >=", text)


class ComposeWiringTest(unittest.TestCase):
    def container_env(self):
        env = {}
        for service in COMPOSE["services"].values():
            for entry in service.get("environment", []) or []:
                name, _, value = str(entry).partition("=")
                env[name] = value
        return env

    def test_batch_size_variables_read_by_the_streams_reach_the_containers(self):
        """The *_MAX_OFFSETS_PER_TRIGGER variables were once read by the code but never passed to Docker."""
        read = set(re.findall(r'get\("([A-Z_]*MAX_OFFSETS_PER_TRIGGER)"', CONFIG))
        self.assertEqual(len(read), 4)
        self.assertEqual(read - set(self.container_env()), set())

    def test_batch_size_variables_are_documented_in_env_example(self):
        for name in re.findall(r"^([A-Z_]*MAX_OFFSETS_PER_TRIGGER)=", ENV_EXAMPLE, flags=re.M):
            self.assertIn(name, self.container_env())
        for name in self.container_env():
            if name.endswith("MAX_OFFSETS_PER_TRIGGER"):
                with self.subTest(var=name):
                    self.assertRegex(ENV_EXAMPLE, rf"(?m)^{name}=", msg="missing from .env.example")

    def test_batch_size_defaults_agree_in_code_compose_and_env_example(self):
        """The cap is value / 30 messages per second: 1000 (33/s) fell behind a ~95/s feed, so the default must be one number."""
        compose_text = (ROOT / "docker-compose.yml").read_text()
        defaults = {name: int(value) for name, value in
                    re.findall(r'get\("([A-Z_]*MAX_OFFSETS_PER_TRIGGER)", "(\d+)"\)', CONFIG)}
        self.assertEqual(len(defaults), 4)
        for name, in_code in defaults.items():
            with self.subTest(var=name):
                in_compose = int(re.search(rf"{name}: \$\{{{name}:-(\d+)\}}", compose_text).group(1))
                in_env_example = int(re.search(rf"(?m)^{name}=(\d+)", ENV_EXAMPLE).group(1))
                self.assertEqual((in_code, in_compose, in_env_example), (in_code,) * 3)
                self.assertGreaterEqual(in_code // 30, 100, "below the ~95 messages/s the live feed delivers")

    def test_variables_without_default_are_documented_in_env_example(self):
        compose_text = (ROOT / "docker-compose.yml").read_text()
        required = set(re.findall(r"\$\{([A-Z_]+)\}", compose_text))
        for name in required:
            with self.subTest(var=name):
                self.assertRegex(ENV_EXAMPLE, rf"(?m)^{name}=", msg="missing from .env.example")

    def test_env_example_holds_no_secret(self):
        match = re.search(r"^AIS_API_KEY=(.*)$", ENV_EXAMPLE, flags=re.M)
        self.assertIsNotNone(match)
        self.assertEqual(match.group(1).strip(), "")


class SparkImageTest(unittest.TestCase):
    """The hot alerts stream uses applyInPandasWithState, which needs pandas and pyarrow inside the image."""

    def setUp(self):
        self.requirements = (PROCESSING_DIR / "requirements.txt").read_text()

    def test_pandas_and_pyarrow_are_pinned(self):
        for package in ("pandas", "pyarrow", "numpy"):
            with self.subTest(package=package):
                self.assertRegex(self.requirements, rf"(?m)^{package}==\d")

    def test_hot_alerts_really_uses_pandas_state(self):
        self.assertIn("applyInPandasWithState", (PROCESSING_DIR / "marineflow/streams/hot_alerts.py").read_text())


if __name__ == "__main__":
    unittest.main()


class IncrementalCutoffTest(unittest.TestCase):
    """An incremental model that filters on max(...) of its own table gets a NULL cutoff while that table is empty, and
    'event_timestamp >= NULL' keeps no rows: a first run that finds nothing leaves the table empty for ever (seen live:
    vessel_speed_anomalies stayed at 0 rows while the same SQL, run by hand, found 938)."""

    def test_the_cutoff_macro_has_a_fallback_for_an_empty_table(self):
        macro = (DBT_DIR / "macros/incremental_cutoff_date.sql").read_text()
        self.assertIn("coalesce(max(", macro)
        self.assertIn("date '1970-01-01'", macro)

    def test_every_incremental_cutoff_uses_the_macro_or_a_fallback(self):
        checked = 0
        for path in (DBT_DIR / "models").rglob("*.sql"):
            text = path.read_text()
            for block in re.findall(r"\{% if is_incremental\(\) %\}(.*?)\{% endif %\}", text, flags=re.S):
                if "incremental_cutoff_date(" in block or ("{{ this }}" in block and "max(" in block):
                    checked += 1
                    with self.subTest(model=path.stem):
                        self.assertTrue("incremental_cutoff_date(" in block or "coalesce(" in block)
        self.assertGreaterEqual(checked, 6)


class DbtVersionTest(unittest.TestCase):
    """Local, CI and the Airflow image run the same dbt (requirements-dbt.txt is the source)."""

    def test_airflow_image_pins_the_requirements_versions(self):
        pins = re.findall(r"^(dbt-[a-z]+)==([\d.]+)$", (ROOT / "requirements-dbt.txt").read_text(), re.M)
        dockerfile = (ROOT / "orchestration" / "Dockerfile").read_text()
        self.assertEqual(len(pins), 2)
        for package, version in pins:
            self.assertIn(f"{package}=={version}", dockerfile)

    def test_ci_installs_the_requirements_file(self):
        self.assertIn("pip install -r requirements-dbt.txt", (ROOT / ".github" / "workflows" / "ci.yml").read_text())

    def test_the_dag_calls_the_image_dbt(self):
        self.assertIn('DBT = "/home/airflow/dbt-venv/bin/dbt"', (ROOT / "orchestration" / "dags" / "marineflow_pipeline.py").read_text())
