"""The README must not rot: its links, images, anchors and headline numbers are checked against the repo."""
import re
import subprocess
import sys
import unittest

import yaml

from helpers import DBT_DIR, ROOT

README = (ROOT / "README.md").read_text()


def collected_tests():
    """Every test pytest collects under tests/ (unittest classes, pytest functions, Spark tests included)."""
    out = subprocess.run([sys.executable, "-m", "pytest", "--collect-only", "-q", str(ROOT / "tests")],
                         capture_output=True, text=True, cwd=ROOT).stdout
    return int(re.search(r"^(\d+) tests? collected", out, flags=re.M).group(1))


def slug(heading):
    """GitHub's anchor for a heading: lower case, punctuation dropped, spaces to hyphens."""
    text = re.sub(r"[^\w\s-]", "", heading.strip().lower())
    return re.sub(r"\s", "-", text)


class LinksTest(unittest.TestCase):
    def test_images_and_relative_links_point_to_existing_files(self):
        targets = re.findall(r"!?\[[^\]]*\]\(([^)]+)\)", README)
        checked = 0
        for target in targets:
            if target.startswith(("http://", "https://", "#", "mailto:")):
                continue
            with self.subTest(target=target):
                self.assertTrue((ROOT / target).exists(), f"{target} does not exist")
            checked += 1
        self.assertGreaterEqual(checked, 2)      # at least the two diagrams

    def test_every_anchor_link_resolves_to_a_heading(self):
        headings = {slug(h) for h in re.findall(r"^#{1,6}\s+(.+)$", README, flags=re.M)}
        for anchor in re.findall(r"\]\(#([^)]+)\)", README):
            with self.subTest(anchor=anchor):
                self.assertIn(anchor, headings)

    def test_diagrams_are_well_formed_xml(self):
        import xml.dom.minidom
        for image in (ROOT / "docs/img").glob("*.svg"):
            with self.subTest(image=image.name):
                xml.dom.minidom.parse(str(image))


class NumbersTest(unittest.TestCase):
    def test_docker_services(self):
        services = yaml.safe_load((ROOT / "docker-compose.yml").read_text())["services"]
        self.assertIn(f"{len(services)} Docker Compose services", README)
        self.assertIn(f"{len(services)} services", README)

    def test_kafka_topics(self):
        init = yaml.safe_load((ROOT / "docker-compose.yml").read_text())["services"]["kafka-init-topics"]
        topics = set(re.findall(r"--topic ([\w-]+)", " ".join(init["command"])))
        self.assertIn(f"{len(topics)} Kafka topics", README)

    def test_gold_models(self):
        gold = list((DBT_DIR / "models/marts").glob("*.sql"))
        self.assertIn(f"{len(gold)} gold models", README)

    def test_unit_test_count(self):
        """The headline number appears in the README and in the architecture diagram."""
        count = collected_tests()
        self.assertIn(f"**{count} unit tests**", README)
        self.assertIn(f"{count} unit tests", (ROOT / "docs/img/architecture.svg").read_text())
        self.assertIn(f"{count} unit tests", README.split("## Tests and CI", 1)[1])

    def test_smoke_test_count(self):
        smoke = len(list((ROOT / "tests/smoke").glob("*_smoke.py")))
        self.assertIn(f"{smoke} Spark smoke test", README)
        self.assertIn(f"{smoke} Spark smoke test", (ROOT / "docs/img/architecture.svg").read_text())

    def test_dag_tasks(self):
        dag = (ROOT / "orchestration/dags/marineflow_pipeline.py").read_text()
        tasks = re.findall(r'task_id="(\w+)"', dag)
        self.assertIn(f"{len(tasks)} tasks", README)

    def test_the_documented_reference_sizes(self):
        from marineflow.reference.flags import MID_TO_FLAG
        from marineflow.reference.geography import MAJOR_PORTS, OCEAN_REGIONS
        from marineflow.reference.vessel_types import VESSEL_TYPES
        self.assertIn(f"{len(MID_TO_FLAG)} MID codes → {len(set(MID_TO_FLAG.values()))} flag states", README)
        self.assertIn(f"{len(VESSEL_TYPES)} AIS ship-type codes", README)
        self.assertIn(f"{len(MAJOR_PORTS)} port zones", README)
        self.assertIn(f"{len(OCEAN_REGIONS)} ocean boxes", README)

    def test_data_tests(self):
        """Data tests (generic and singular, unit tests excluded), counted from the dbt YAML and tests/ folder."""
        generic = 0
        for path in [*(DBT_DIR / "models").rglob("*.yml"), *(DBT_DIR / "seeds").rglob("*.yml")]:
            doc = yaml.safe_load(path.read_text()) or {}
            for node in (doc.get("models", []) + doc.get("seeds", [])
                         + [t for s in doc.get("sources", []) for t in s.get("tables", [])]):
                generic += len(node.get("tests", node.get("data_tests", [])) or [])
                for column in node.get("columns", []) or []:
                    generic += len(column.get("tests", column.get("data_tests", [])) or [])
        singular = len(list((DBT_DIR / "tests").glob("*.sql")))
        self.assertIn(f"**{generic + singular} data tests**", README)

    def test_streams(self):
        from marineflow.streams import STREAMS
        self.assertIn(f"{len(STREAMS)} streams", README)


if __name__ == "__main__":
    unittest.main()
