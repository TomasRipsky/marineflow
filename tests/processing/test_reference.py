from pathlib import Path

import pytest
import yaml

from marineflow.reference import ais, detection, flags, geography, vessel_types

ROOT = Path(__file__).resolve().parents[2]
# The 65 MIDs of the pipeline's first flag table, each checked against the source.
FIRST_TABLE = (
    "204:PT 211:DE 215:MT 218:DE 219:DK 220:DK 224:ES 225:ES 226:FR 227:FR 228:FR 229:MT 232:GB 233:GB 234:GB "
    "235:GB 244:NL 245:NL 246:NL 247:IT 248:MT 249:MT 255:PT 256:MT 257:NO 258:NO 259:NO 263:PT 265:SE 266:SE "
    "269:CH 271:TR 273:RU 275:LV 276:EE 277:LT 278:SI 303:US 338:US 366:US 367:US 368:US 369:US 412:CN 413:CN "
    "414:CN 416:TW 431:JP 432:JP 440:KR 441:KR 477:HK 503:AU 512:NZ 518:CK 632:GN 636:LR 637:LR 657:NG 667:SL "
    "674:TZ 677:TZ 701:AR 710:BR 720:BO")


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

    def test_codes_of_the_first_table_are_kept(self):
        first = dict(pair.split(":") for pair in FIRST_TABLE.split())
        assert {mid: flags.MID_TO_FLAG.get(mid) for mid in first} == first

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


@pytest.mark.parametrize("code,category", [
    (0, "unknown"), (20, "wing_in_ground"), (30, "fishing"), (36, "sailing_or_pleasure"), (40, "high_speed_craft"),
    (52, "tug"), (60, "passenger"), (70, "cargo"), (80, "tanker"), (99, "other"),
])
def test_vessel_types(code, category):
    assert vessel_types.VESSEL_TYPES[code] == category


def test_destination_junk():
    assert {"", "N/A", "TBD", "UNKNOWN", "0"} <= vessel_types.DESTINATION_JUNK
    assert "BARCELONA" not in vessel_types.DESTINATION_JUNK


def test_major_ports():
    assert len(geography.MAJOR_PORTS) == 15
    assert ("Barcelona", "ES") in {(name, country) for _, _, _, name, country in geography.MAJOR_PORTS}


def test_nav_status():
    assert (ais.NAV_STATUS[0], ais.NAV_STATUS[1], ais.NAV_STATUS[5], ais.NAV_STATUS[15]) == \
        ("under_way_engine", "at_anchor", "moored", "undefined")
    assert not {9, 10, 13} & set(ais.NAV_STATUS)


@pytest.mark.parametrize("lat,lon,region", [
    (40.7, -74.0, "atlantic_ocean"), (31.2, 121.5, "pacific_west"), (33.7, -118.2, "pacific_east"),
    (18.9, 72.8, "indian_ocean"), (70.0, 0.0, "arctic_ocean"), (-70.0, 0.0, "southern_ocean"),
])
def test_ocean_regions(lat, lon, region):
    assert geography.ocean_region(lat, lon) == region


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
