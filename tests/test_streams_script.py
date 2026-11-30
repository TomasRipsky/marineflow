"""The new stream layout: docker-compose services, scripts/streams.sh and the Prometheus targets must agree."""
import os
import re
import subprocess
import unittest

import yaml

from helpers import ROOT
from test_jobs_script import flags

SCRIPT = ROOT / "scripts" / "streams.sh"
TEXT = SCRIPT.read_text()
JOBS = (ROOT / "scripts" / "jobs.sh").read_text()
README = (ROOT / "README.md").read_text()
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


def command(stream):
    return " ".join(service(stream)["command"]).replace("$$", "$")  # Compose escapes $ as $$


class StreamsScriptTest(unittest.TestCase):
    def test_script_is_valid_bash_and_executable(self):
        self.assertTrue(os.access(SCRIPT, os.X_OK))
        self.assertEqual(subprocess.run(["bash", "-n", str(SCRIPT)], capture_output=True).returncode, 0)
        self.assertIn("set -euo pipefail", TEXT)

    def test_the_five_streams_of_contract_c1(self):
        self.assertEqual(sorted(STREAMS), sorted(SIZING))

    def test_start_refuses_while_the_old_job_runs_and_jobs_sh_mirrors_it(self):
        start = TEXT.split("start_stream() {", 1)[1].split("\n}\n", 1)[0]
        self.assertLess(start.index("old_job_alive"), start.index("compose up -d"))
        self.assertIn("SparkSubmit.*spark_streaming/$1.py", TEXT)
        start_job = JOBS.split("start_job() {", 1)[1].split("\n}\n", 1)[0]
        self.assertLess(start_job.index("stream_container_of"), start_job.index("docker exec -d"))

    def test_old_and_new_containers_of_each_role_match_the_compose_file(self):
        names = {s["container_name"] for s in COMPOSE["services"].values() if "container_name" in s}
        for stream in STREAMS:
            with self.subTest(stream=stream):
                self.assertEqual(service(stream)["container_name"], "marineflow-stream-" + stream.replace("_", "-"))
        for old in ["marineflow-spark-bronze", "marineflow-spark-bronze-metadata", "marineflow-spark-silver-positions",
                    "marineflow-spark-silver-metadata", "marineflow-spark-hot-alerts"]:
            self.assertIn(old, names)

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
    def test_every_stream_runs_run_py_under_the_streams_profile_supervised_by_docker(self):
        for stream in STREAMS:
            with self.subTest(stream=stream):
                s = service(stream)
                self.assertEqual(s["profiles"], ["streams"])
                self.assertEqual(s["restart"], "unless-stopped")
                self.assertEqual(s["image"], "marineflow-spark:3.5.0")
                self.assertTrue(command(stream).startswith("exec /opt/spark/bin/spark-submit "))
                self.assertTrue(command(stream).endswith("/opt/spark/processing/marineflow/run.py $STREAM"))
                env = s["environment"]
                self.assertEqual(env["STREAM"], stream)
                self.assertEqual((env["SPARK_MASTER"], env["DRIVER_MEMORY"]), SIZING[stream])
                self.assertEqual(env["PYTHONPATH"], "/opt/spark/processing")
                self.assertTrue(any(v.endswith(":" + env["STOP_MARKER_DIR"]) for v in s["volumes"]))

    def test_gcs_streams_use_the_flags_of_the_readme_template(self):
        template = re.search(r"docker exec -it marineflow-spark-bronze (/opt/spark/bin/spark-submit [^\n]+)", README).group(1)
        expected = {f for f in flags(template) if not f.startswith(("--master", "--driver-memory", "--packages"))}
        for stream in STREAMS:
            if stream == "hot_alerts":
                continue
            with self.subTest(stream=stream):
                self.assertEqual(flags(command(stream)), expected)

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

    def test_the_old_services_stay_outside_the_profile(self):
        for name in ["spark-bronze", "spark-bronze-metadata", "spark-silver-positions", "spark-silver-metadata",
                     "spark-hot-alerts"]:
            with self.subTest(service=name):
                self.assertNotIn("profiles", COMPOSE["services"][name])
                self.assertEqual(COMPOSE["services"][name]["entrypoint"], ["/bin/sleep", "infinity"])


class LakeMaintenanceTest(unittest.TestCase):
    def test_it_runs_run_py_maintain_like_a_gcs_stream(self):
        s = service(MAINTENANCE)
        self.assertEqual(MAINTENANCE, "lake_maintenance")
        self.assertEqual((s["profiles"], s["restart"], s["image"]), (["streams"], "unless-stopped", "marineflow-spark:3.5.0"))
        self.assertEqual(s["container_name"], "marineflow-lake-maintenance")
        self.assertEqual(s["environment"]["STREAM"], "maintain")
        self.assertEqual(s["command"], service("bronze_positions")["command"])
        self.assertTrue(any(v.endswith(":" + s["environment"]["STOP_MARKER_DIR"]) for v in s["volumes"]))

    def test_streams_sh_starts_stops_and_reports_it(self):
        self.assertIn('ALL_SERVICES=("${ALL_STREAMS[@]}" "$MAINTENANCE")', TEXT)
        self.assertIn('if [ "$1" = "$MAINTENANCE" ]; then echo lake-maintenance', TEXT)
        self.assertIn('echo "${ALL_SERVICES[@]}"', TEXT.split("streams_or_all()", 1)[1].split("\n", 1)[0])
        self.assertIn('for stream in "${ALL_SERVICES[@]}"', TEXT.split("cmd_status()", 1)[1])
        self.assertIn('[ "$1" != "$MAINTENANCE" ]', TEXT.split("old_job_alive()", 1)[1].split("\n", 1)[0])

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

    def test_the_four_old_targets_stay_with_the_same_labels(self):
        for name, (role, entity) in {"spark-bronze-positions": ("bronze", "positions"),
                                     "spark-bronze-metadata": ("bronze", "metadata"),
                                     "spark-silver-positions": ("silver", "positions"),
                                     "spark-silver-metadata": ("silver", "metadata")}.items():
            with self.subTest(job=name):
                self.assertEqual(self.TARGETS[name]["labels"], {"job_role": role, "entity": entity})


if __name__ == "__main__":
    unittest.main()


def test_streams_run_under_an_init_process():
    import yaml
    from pathlib import Path
    compose = yaml.safe_load((Path(__file__).resolve().parents[1] / "docker-compose.yml").read_text())
    for name, service in compose["services"].items():
        if name.startswith("stream-") or name == "lake-maintenance":
            assert service.get("init") is True, name
