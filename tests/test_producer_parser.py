"""The producer's routing: Class A and Class B position and static messages go to the right topic."""
import importlib.util

import pytest

from helpers import ROOT

_spec = importlib.util.spec_from_file_location("ais_parser", ROOT / "ingestion/ais_producer/parser.py")
parser = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(parser)


def message(kind, body, mmsi=338000001, time_utc="2026-09-27 10:00:00.123456789 +0000 UTC"):
    return {"MessageType": kind, "Message": {kind: body}, "MetaData": {"MMSI": mmsi, "time_utc": time_utc}}


@pytest.mark.parametrize("kind", ["PositionReport", "StandardClassBPositionReport", "ExtendedClassBPositionReport"])
def test_position_reports_go_to_positions(kind):
    payload, topic = parser.parse_message(message(kind, {"Latitude": 40.1, "Longitude": -74.0}))
    assert topic == "positions"
    assert payload["MetaData"]["time_utc"] == "2026-09-27T10:00:00.123456+00:00"


@pytest.mark.parametrize("kind,body", [
    ("ShipStaticData", {"Name": "SHIP"}),
    ("StaticDataReport", {"PartNumber": False, "ReportA": {"Name": "SEA BREEZE"}}),
    ("StaticDataReport", {"PartNumber": True, "ReportB": {"ShipType": 37}}),
])
def test_static_messages_go_to_metadata(kind, body):
    assert parser.parse_message(message(kind, body))[1] == "metadata"


def test_class_b_position_without_a_position_and_unknown_types_are_dropped():
    bad = message("StandardClassBPositionReport", {"Latitude": 91, "Longitude": 181})
    assert parser.parse_message(bad) == (None, None)
    assert parser.parse_message(message("BaseStationReport", {})) == (None, None)


def test_the_subscription_asks_for_every_routed_type():
    config = (ROOT / "ingestion/ais_producer/config.py").read_text()
    for kind in parser.POSITION_TYPES + parser.STATIC_TYPES:
        assert '"{}"'.format(kind) in config
