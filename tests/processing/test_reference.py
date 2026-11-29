from pathlib import Path

import pytest
import yaml

from marineflow.reference import ais, detection, flags, geography, vessel_types

ROOT = Path(__file__).resolve().parents[2]


class TestFlags:
    def test_table_size_and_range(self):
        assert len(flags.MID_TO_FLAG) == 291
        assert all(201 <= int(mid) <= 775 for mid in flags.MID_TO_FLAG)
        assert all(len(code) == 2 and code.isupper() for code in flags.MID_TO_FLAG.values())

    @pytest.mark.parametrize("mid,code", [
        # Rows of the verbatim source (Wikipedia, revision 1385616026)
        ("201", "AL"), ("229", "MT"), ("238", "HR"), ("303", "US"), ("351", "PA"), ("374", "PA"),
        ("412", "CN"), ("477", "HK"), ("538", "MH"), ("563", "SG"), ("636", "LR"), ("637", "LR"),
        ("204", "PT"), ("255", "PT"), ("608", "SH"), ("501", "TF"), ("775", "VE"), ("443", "PS"),
    ])
    def test_spot_checks_against_the_source(self, mid, code):
        assert flags.MID_TO_FLAG[mid] == code

    def test_shared_mid_names_no_flag(self):
        assert "306" not in flags.MID_TO_FLAG

    def test_every_old_code_is_kept(self):
        import helpers  # noqa: F401  (puts processing/spark_streaming on sys.path)
        from reference_data import MID_MAP
        assert {mid: flags.MID_TO_FLAG.get(mid) for mid in MID_MAP} == MID_MAP

    @pytest.mark.parametrize("mmsi,valid", [
        ("224123456", True), ("775000001", True), ("200123456", False), ("776123456", False),
        ("22412345", False), ("2241234567", False), ("22412345X", False), (None, False),
    ])
    def test_valid_mmsi(self, mmsi, valid):
        assert flags.is_valid_mmsi(mmsi) is valid

    def test_flag_of(self):
        assert flags.flag_of("224123456") == "ES"
        assert flags.flag_of("306123456") is None
        assert flags.flag_of("22412345") is None


class TestImo:
    @pytest.mark.parametrize("imo", [9074729, 9176187, 9321483, "8814275"])
    def test_valid(self, imo):
        assert ais.is_valid_imo(imo)

    @pytest.mark.parametrize("imo", [0, 9074728, 907472, 90747290, "0907472", "abcdefg"])
    def test_invalid(self, imo):
        assert not ais.is_valid_imo(imo)


def test_sentinels():
    assert (ais.SOG_NOT_AVAILABLE, ais.COG_NOT_AVAILABLE, ais.HEADING_NOT_AVAILABLE) == (102.3, 360.0, 511)


def test_vessel_types_match_the_old_job():
    from helpers import SPARK_DIR, const
    assert vessel_types.VESSEL_TYPES == const(SPARK_DIR / "silver_metadata.py", "VESSEL_TYPE_MAP")
    assert vessel_types.DESTINATION_JUNK == const(SPARK_DIR / "silver_metadata.py", "DESTINATION_JUNK")


def test_geography_and_nav_status_match_the_old_job():
    from helpers import SPARK_DIR, const
    old = SPARK_DIR / "silver_positions.py"
    assert geography.OCEAN_REGIONS == const(old, "OCEAN_REGIONS")
    assert geography.MAJOR_PORTS == const(old, "MAJOR_PORTS")
    assert ais.NAV_STATUS == const(old, "NAV_STATUS_MAP")


def test_ocean_region_first_match_wins():
    assert geography.ocean_region(41.3, 2.1) == "mediterranean"
    assert geography.ocean_region(43.5, 34.0) == geography.OPEN_OCEAN


class TestDetectionThresholds:
    C3 = {"MIN_PING_INTERVAL_SECONDS": 30, "MIN_JUMP_DISTANCE_M": 100, "POSITION_JUMP_KNOTS": 60,
          "AIS_GAP_MINUTES": 120, "LOITER_MIN_SOG": 0.1, "LOITER_MAX_SOG": 4.0, "LOITER_MIN_MINUTES": 180,
          "LOITER_SESSION_BREAK_MINUTES": 60, "SUDDEN_SPEED_CHANGE_KNOTS": 10}

    def test_values_are_the_contract(self):
        assert {name: getattr(detection, name) for name in detection.SHARED_WITH_DBT} == self.C3

    def test_dbt_vars_are_equal(self):
        project = yaml.safe_load((ROOT / "transformation/dbt/dbt_project.yml").read_text())
        dbt_vars = project.get("vars", {})
        assert {name: dbt_vars.get(name.lower()) for name in detection.SHARED_WITH_DBT} == self.C3
