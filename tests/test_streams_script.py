"""The streams: docker-compose services, scripts/streams.sh and the Prometheus targets must agree."""
import os
import re
import subprocess
import unittest

import yaml

from helpers import ROOT

SCRIPT = ROOT / "scripts" / "streams.sh"
TEXT = SCRIPT.read_text()
COMPOSE = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
PROMETHEUS = yaml.safe_load((ROOT / "monitoring" / "prometheus" / "prometheus.yml").read_text())

STREAMS = re.search(r"ALL_STREAMS=\(([^)]*)\)", TEXT).group(1).split()
MAINTENANCE = re.search(r"^MAINTENANCE=(\w+)", TEXT, re.M).group(1)
# Design 5.4: master and driver memory per stream.
SIZING = {"bronze_positions": ("local[2]", "1g"), "silver_positions": ("local[2]", "1g"),
          "bronze_metadata": ("local[2]", "512m"), "silver_metadata": ("local[2]", "512m"),
          "hot_alerts": ("local[2]", "1g")}
LABELS = {"bronze_positions": ("bronze", "positions"), "silver_positions": ("silver", "positions"),
          "bronze_metadata": ("bronze", "metadata"), "silver_metadata": ("silver", "metadata"),
          "hot_alerts": ("hot", "alerts")}


def service(stream):
    if stream == MAINTENANCE:
        return COMPOSE["services"]["lake-maintenance"]
    return COMPOSE["services"]["stream-" + stream.replace("_", "-")]


def flags(command):
    """The spark-submit options of a command line, as a set of 'flag value' strings."""
    found = set(re.findall(r"--conf [\w.]+=[\w.:/\-]+", command))
    found |= set(re.findall(r"--(?:master|driver-memory|packages|jars|driver-class-path) [\w.:/\-\[\]$]+", command))
    return found


def command(stream):
    return " ".join(service(stream)["command"]).replace("$$", "$")  # Compose escapes $ as $$


class StreamsScriptTest(unittest.TestCase):
    def test_script_is_valid_bash_and_executable(self):
        self.assertTrue(os.access(SCRIPT, os.X_OK))
        self.assertEqual(subprocess.run(["bash", "-n", str(SCRIPT)], capture_output=True).returncode, 0)
        self.assertIn("set -euo pipefail", TEXT)

    def test_the_five_streams_of_contract_c1(self):
        self.assertEqual(sorted(STREAMS), sorted(SIZING))

    def test_containers_match_the_compose_file(self):
        for stream in STREAMS:
            with self.subTest(stream=stream):
                self.assertEqual(service(stream)["container_name"], "marineflow-stream-" + stream.replace("_", "-"))

    def test_the_streams_are_the_default_compose_layout(self):
        self.assertIn('compose() { docker compose "$@"; }', TEXT)
        self.assertNotIn("--profile", TEXT)
        for name, s in COMPOSE["services"].items():
            with self.subTest(service=name):
                self.assertNotIn("profiles", s)

    def test_the_spark_image_is_built_once(self):
        built = [name for name, s in COMPOSE["services"].items()
                 if s.get("image") == "marineflow-spark:3.5.0" and "build" in s]
        self.assertEqual(built, ["stream-bronze-positions"])
        self.assertEqual(COMPOSE["services"]["stream-bronze-positions"]["build"]["context"], "./processing")

    def test_stop_uses_the_marker_of_contract_c1(self):
        self.assertIn('touch "$MARKER_DIR/$stream.stop"', TEXT)
        self.assertIn("MARKER_DIR=/opt/spark/run", TEXT)

    def test_the_readme_documents_every_command_and_stream(self):
        doc = (ROOT / "scripts" / "README.md").read_text()
        for cmd in re.findall(r"^  (start|stop|status|logs)\)", TEXT, re.M):
            with self.subTest(command=cmd):
                self.assertIn(f"scripts/streams.sh {cmd}", doc)
        for name in STREAMS + re.findall(r'^(\w+)="\$\{\1:-', TEXT, re.M):
            with self.subTest(name=name):
                self.assertIn(f"`{name}`", doc)


class StreamServicesTest(unittest.TestCase):
    def test_every_stream_runs_run_py_supervised_by_docker(self):
        for stream in STREAMS:
            with self.subTest(stream=stream):
                s = service(stream)
                self.assertEqual(s["restart"], "unless-stopped")
                self.assertEqual(s["image"], "marineflow-spark:3.5.0")
                self.assertTrue(command(stream).startswith("exec /opt/spark/bin/spark-submit "))
                self.assertTrue(command(stream).endswith("/opt/spark/processing/marineflow/run.py $STREAM"))
                env = s["environment"]
                self.assertEqual(env["STREAM"], stream)
                self.assertEqual((env["SPARK_MASTER"], env["DRIVER_MEMORY"]), SIZING[stream])
                self.assertEqual(env["PYTHONPATH"], "/opt/spark/processing")
                self.assertTrue(any(v.endswith(":" + env["STOP_MARKER_DIR"]) for v in s["volumes"]))

    def test_gcs_streams_use_the_gcs_submit_anchor(self):
        anchor = COMPOSE["x-gcs-submit"].replace("$$", "$")
        self.assertEqual(flags(anchor), {
            "--master $SPARK_MASTER", "--driver-memory $DRIVER_MEMORY",
            "--conf spark.ui.prometheus.enabled=true",
            "--conf spark.sql.streaming.metricsEnabled=true",
            "--conf spark.hadoop.fs.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem",
            "--conf spark.hadoop.fs.AbstractFileSystem.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS",
            "--conf spark.hadoop.google.cloud.auth.type=APPLICATION_DEFAULT",
            "--conf spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version=2",
            "--conf spark.hadoop.mapreduce.fileoutputcommitter.cleanup.skipped=true",
            "--jars /opt/spark/processing/jars/gcs-connector-hadoop3-latest.jar",
            "--driver-class-path /opt/spark/processing/jars/gcs-connector-hadoop3-latest.jar"})
        self.assertTrue((ROOT / "processing/jars/gcs-connector-hadoop3-latest.jar").exists())
        for stream in STREAMS + [MAINTENANCE]:
            if stream == "hot_alerts":
                continue
            with self.subTest(stream=stream):
                self.assertEqual(command(stream), anchor)

    def test_no_service_downloads_packages_the_image_bakes_them(self):
        dockerfile = (ROOT / "processing" / "Dockerfile").read_text()
        for package in ("org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0", "io.delta:delta-spark_2.12:3.2.0"):
            self.assertIn(package, dockerfile)
        for name in STREAMS + [MAINTENANCE]:
            with self.subTest(stream=name):
                self.assertNotIn("--packages", command(name))

    def test_hot_alerts_gets_no_gcs_jars_and_its_v2_checkpoint(self):
        hot = command("hot_alerts")
        self.assertNotIn("gcs-connector", hot)
        self.assertIn("spark.sql.streaming.metricsEnabled=true", hot)
        checkpoint = service("hot_alerts")["environment"]["HOT_ALERTS_CHECKPOINT_DIR"]
        self.assertTrue(checkpoint.endswith("/hot_alerts_v2"))
        self.assertTrue(any(v.endswith(":" + checkpoint) for v in service("hot_alerts")["volumes"]))

    def test_every_stream_gets_the_micro_batch_caps(self):
        for stream in STREAMS:
            env = service(stream)["environment"]
            for var in ["BRONZE_MAX_OFFSETS_PER_TRIGGER", "SILVER_MAX_OFFSETS_PER_TRIGGER",
                        "BRONZE_METADATA_MAX_OFFSETS_PER_TRIGGER", "METADATA_MAX_OFFSETS_PER_TRIGGER"]:
                self.assertIn(var, env, stream)

    def test_every_spark_service_is_a_stream(self):
        spark = {name for name, s in COMPOSE["services"].items() if s.get("image") == "marineflow-spark:3.5.0"}
        self.assertEqual(spark, {service(name)["container_name"].replace("marineflow-", "")
                                 for name in STREAMS + [MAINTENANCE]})


class LakeMaintenanceTest(unittest.TestCase):
    def test_it_runs_run_py_maintain_like_a_gcs_stream(self):
        s = service(MAINTENANCE)
        self.assertEqual(MAINTENANCE, "lake_maintenance")
        self.assertEqual((s["restart"], s["image"]), ("unless-stopped", "marineflow-spark:3.5.0"))
        self.assertEqual(s["container_name"], "marineflow-lake-maintenance")
        self.assertEqual(s["environment"]["STREAM"], "maintain")
        self.assertEqual(s["command"], service("bronze_positions")["command"])
        self.assertTrue(any(v.endswith(":" + s["environment"]["STOP_MARKER_DIR"]) for v in s["volumes"]))

    def test_streams_sh_starts_stops_and_reports_it(self):
        self.assertIn('ALL_SERVICES=("${ALL_STREAMS[@]}" "$MAINTENANCE")', TEXT)
        self.assertIn('if [ "$1" = "$MAINTENANCE" ]; then echo lake-maintenance', TEXT)
        self.assertIn('echo "${ALL_SERVICES[@]}"', TEXT.split("streams_or_all()", 1)[1].split("\n", 1)[0])
        self.assertIn('for stream in "${ALL_SERVICES[@]}"', TEXT.split("cmd_status()", 1)[1])

    def test_it_needs_no_prometheus_target(self):
        jobs = {c["job_name"] for c in PROMETHEUS["scrape_configs"]}
        self.assertNotIn("lake-maintenance", jobs)


class StreamTargetsTest(unittest.TestCase):
    TARGETS = {c["job_name"]: c["static_configs"][0] for c in PROMETHEUS["scrape_configs"]}

    def test_every_stream_has_a_target_with_the_labels_of_its_role(self):
        for stream in STREAMS:
            name = "stream-" + stream.replace("_", "-")
            with self.subTest(stream=stream):
                target = self.TARGETS[name]
                self.assertEqual(target["targets"], [name + ":4040"])
                role, entity = LABELS[stream]
                self.assertEqual(target["labels"], {"job_role": role, "entity": entity})

    def test_only_the_streams_and_kafka_are_scraped(self):
        self.assertEqual(set(self.TARGETS), {"stream-" + s.replace("_", "-") for s in STREAMS} | {"kafka-exporter"})


if __name__ == "__main__":
    unittest.main()


def test_streams_run_under_an_init_process():
    import yaml
    from pathlib import Path
    compose = yaml.safe_load((Path(__file__).resolve().parents[1] / "docker-compose.yml").read_text())
    for name, service in compose["services"].items():
        if name.startswith("stream-") or name == "lake-maintenance":
            assert service.get("init") is True, name
