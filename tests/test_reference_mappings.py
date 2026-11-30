"""Reference mappings must be consistent across the processing package and dbt."""
import re
import sys
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
MARTS = ROOT / "transformation" / "dbt" / "models" / "marts"
SOURCES = ROOT / "transformation" / "dbt" / "models" / "staging" / "sources.yml"
sys.path.insert(0, str(ROOT / "processing"))

from marineflow.reference import ais, geography  # noqa: E402
from marineflow.reference.vessel_types import OTHER, VESSEL_TYPES  # noqa: E402


class VesselTypeMappingTest(unittest.TestCase):
    def test_codes(self):
        expected = {0: "unknown", 20: "wing_in_ground", 29: "wing_in_ground", 30: "fishing", 31: "tug",
                    32: "tug", 33: "special_craft", 36: "sailing_or_pleasure", 40: "high_speed_craft",
                    50: "special_craft", 52: "tug", 60: "passenger", 70: "cargo", 80: "tanker", 90: OTHER}
        for code, category in expected.items():
            with self.subTest(code=code):
                self.assertEqual(VESSEL_TYPES.get(code), category)

    def test_reserved_codes_fall_back(self):
        for code in (1, 19, 38, 39):
            self.assertNotIn(code, VESSEL_TYPES)


class CrossLayerCategoryTest(unittest.TestCase):
    """Every category Silver can emit must be handled by dbt."""

    def setUp(self):
        self.silver = set(VESSEL_TYPES.values()) | {OTHER}
        project = yaml.safe_load((MARTS.parents[1] / "dbt_project.yml").read_text())
        self.limits = set(project["vars"]["vessel_type_speed_limits"])
        self.limits_sql = (MARTS / "vessel_speed_anomalies.sql").read_text()
        sources = yaml.safe_load(SOURCES.read_text())
        column = next(c for s in sources["sources"] for t in s["tables"] if t["name"] == "vessel_metadata"
                      for c in t.get("columns", []) if c["name"] == "vessel_type_normalized")
        tests = column.get("data_tests") or column.get("tests")
        self.accepted = set(next(t["accepted_values"] for t in tests if "accepted_values" in t)["values"])
        self.port_sql = (MARTS / "port_traffic.sql").read_text()

    def test_every_category_has_a_speed_limit(self):
        self.assertEqual(self.silver - self.limits, set())
        self.assertIn("unknown", self.limits)
        self.assertIn("var('vessel_type_speed_limits')", self.limits_sql)

    def test_accepted_values_match_silver_and_limits(self):
        self.assertEqual((self.silver | {"unknown"}) - self.accepted, set())
        self.assertEqual(self.accepted - self.limits, set())

    def test_port_traffic_counts_every_category_or_the_catch_all(self):
        named = set(re.findall(r"vessel_type_normalized = '([a-z_]+)'", self.port_sql))
        self.assertEqual(self.silver - named, {"other", "unknown", "wing_in_ground"})

    def test_port_traffic_breakdown_is_tested(self):
        self.assertIn("vessel_type_breakdown_sums_to_unique_vessels", (MARTS / "schema.yml").read_text())


class NavigationalStatusTest(unittest.TestCase):
    def test_labels_match_the_loitering_filter(self):
        self.assertEqual((ais.NAV_STATUS[1], ais.NAV_STATUS[5]), ("at_anchor", "moored"))
        loitering = (MARTS / "vessel_loitering.sql").read_text()
        self.assertIn("not in ('at_anchor', 'moored')", loitering)
        self.assertIn("navigational_status is null", loitering)

    def test_reserved_codes_are_left_to_the_unknown_fallback(self):
        self.assertTrue({11, 12, 14} <= set(ais.NAV_STATUS))
        self.assertFalse({9, 10, 13} & set(ais.NAV_STATUS))


class OceanRegionTest(unittest.TestCase):
    def test_reference_points(self):
        cases = {
            "Barcelona": (41.3, 2.1, "mediterranean"), "Piraeus": (37.9, 23.7, "mediterranean"),
            "Port Said": (31.26, 32.3, "mediterranean"), "Gibraltar": (36.1, -5.35, "mediterranean"),
            "Bay of Biscay": (45.0, -3.0, "atlantic_ocean"), "Rotterdam": (51.9, 4.1, "atlantic_ocean"),
            "Santos": (-23.9, -46.3, "atlantic_ocean"), "Black Sea": (43.5, 34.0, "open_ocean"),
            "Arctic": (70.0, 20.0, "arctic_ocean"), "Southern Ocean": (-70.0, 0.0, "southern_ocean"),
            "Los Angeles": (33.7, -118.2, "pacific_east"), "Mumbai": (18.9, 72.8, "indian_ocean"),
            "New York": (40.7, -74.0, "atlantic_ocean"), "Gulf of Mexico": (28.5, -90.0, "atlantic_ocean"),
            "Colon": (9.4, -79.9, "atlantic_ocean"), "Acapulco": (16.8, -99.9, "pacific_east"),
            "Shanghai": (31.2, 121.5, "pacific_west"), "Singapore": (1.26, 103.8, "pacific_west"),
            "Malacca Strait": (3.0, 100.5, "indian_ocean"), "Colombo": (6.9, 79.8, "indian_ocean"),
        }
        for name, (lat, lon, expected) in cases.items():
            with self.subTest(place=name):
                self.assertEqual(geography.ocean_region(lat, lon), expected)

    def test_every_major_port_is_in_a_named_region(self):
        for lat, lon, _radius, name, _country in geography.MAJOR_PORTS:
            with self.subTest(port=name):
                self.assertNotEqual(geography.ocean_region(lat, lon), geography.OPEN_OCEAN)


if __name__ == "__main__":
    unittest.main()
