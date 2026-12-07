"""Hot path state machine with the C3 gating, on a fake GroupState (the real one: tests/smoke)."""
import pandas as pd
import pytest

from helpers import FakeState
from marineflow.reference.detection import AIS_GAP_MINUTES, HOT_ALERT_COOLDOWN_MINUTES
from marineflow.transforms.hot import alerts

MMSI = "224000001"
T0 = pd.Timestamp("2026-09-28T10:00:00+00:00")


def at(seconds):
    return (T0 + pd.Timedelta(seconds=seconds)).isoformat()


def north_nm(nm):
    """Latitude offset for a displacement of nm nautical miles due north."""
    return nm / 60.0


def run(pings, state=None):
    """pings: (seconds after T0, lat, lon, sog), each in its own micro-batch. Returns (alert types, state)."""
    state = state or FakeState(fields=alerts.VesselState._fields)
    raised = []
    for seconds, lat, lon, sog in pings:
        frame = pd.DataFrame([{"MMSI": MMSI, "Latitude": lat, "Longitude": lon, "Sog": sog, "time_utc": at(seconds)}])
        for out in alerts.process_vessel((MMSI,), iter([frame]), state):
            raised += out["alert_type"].tolist()
    return raised, state


def test_state_namedtuple_matches_state_schema_field_order():
    pytest.importorskip("pyspark")
    assert [f.name for f in alerts.state_schema().fields] == list(alerts.VesselState._fields)
    assert [f.name for f in alerts.output_schema().fields] == list(alerts.OUTPUT_FIELDS)


def test_pings_closer_than_the_minimum_interval_are_not_measured():
    # 1 nm in 10 s would be 360 kn; under the minimum interval it is not measured at all.
    raised, state = run([(0, 10.0, 10.0, 10.0), (10, 10.0 + north_nm(1), 10.0, 25.0)])
    assert raised == []
    assert alerts.VesselState(*state.value).last_time_utc == at(0)  # the reference ping stays


def test_reported_sog_jump_the_track_does_not_confirm_raises_nothing():
    # SOG goes 5 -> 20 kn while the vessel does not move: a transponder reading error.
    raised, _ = run([(0, 10.0, 10.0, 5.0), (10, 10.0, 10.0, 5.0), (40, 10.0, 10.0, 20.0)])
    assert raised == []


def test_sudden_speed_change_confirmed_by_the_track_and_held_one_more_interval():
    # 2.5 nm in 30 min (5 kn), then 10 nm in 30 min (20 kn) with the reported SOG following: a candidate.
    # It is raised only once the next interval holds the new speed (another 10 nm in 30 min at 20 kn).
    pings = [(0, 10.0, 10.0, 5.0), (1800, 10.0 + north_nm(2.5), 10.0, 5.0),
             (3600, 10.0 + north_nm(12.5), 10.0, 20.0)]
    raised, _ = run(pings)
    assert raised == []
    raised, _ = run(pings + [(5400, 10.0 + north_nm(22.5), 10.0, 20.0)])
    assert raised == ["SUDDEN_SPEED_CHANGE"]


def test_speed_change_that_does_not_hold_raises_nothing():
    # GPS noise on 30 s intervals: 0 m, then 400 m (26 kn), then back to 0 m, with a SOG glitch 2 -> 14 -> 2.
    raised, _ = run([(0, 10.0, 10.0, 2.0), (30, 10.0, 10.0, 2.0), (60, 10.0 + north_nm(400 / 1852), 10.0, 14.0),
                     (90, 10.0 + north_nm(400 / 1852), 10.0, 2.0)])
    assert raised == []


def test_position_jump_clears_a_pending_speed_change():
    pings = [(0, 10.0, 10.0, 5.0), (1800, 10.0 + north_nm(2.5), 10.0, 5.0),
             (3600, 10.0 + north_nm(12.5), 10.0, 20.0), (5400, 10.0 + north_nm(102.5), 10.0, 20.0)]
    raised, state = run(pings)
    assert raised == []
    assert alerts.VesselState(*state.value).pending_sog is None


def test_same_alert_type_is_rate_limited_per_vessel():
    # 40 kn for an hour in 30 min steps: one OVER_SPEED_LIMIT, the second inside the cooldown is dropped.
    steps = [(i * 1800, 10.0 + north_nm(20 * i), 10.0, 38.0) for i in range(3)]
    raised, _ = run(steps)
    assert HOT_ALERT_COOLDOWN_MINUTES * 60 > 1800
    assert raised == ["OVER_SPEED_LIMIT"]


def test_same_alert_type_is_raised_again_after_the_cooldown():
    gap = HOT_ALERT_COOLDOWN_MINUTES * 60
    raised, _ = run([(0, 10.0, 10.0, 38.0), (gap, 10.0 + north_nm(40 * gap / 3600), 10.0, 38.0),
                     (2 * gap, 10.0 + north_nm(80 * gap / 3600), 10.0, 38.0)])
    assert raised == ["OVER_SPEED_LIMIT", "OVER_SPEED_LIMIT"]


def test_jitter_below_the_minimum_distance_is_no_speed():
    reference = alerts.VesselState(10.0, 10.0, 10.0, None, at(0), None, None, None, None)
    jitter = alerts.compare(reference, 10.0 + north_nm(50 / 1852), 10.0, 10.0, 30)
    moved = alerts.compare(reference, 10.0 + north_nm(150 / 1852), 10.0, 10.0, 30)
    assert jitter.calc_speed == 0.0
    assert moved.calc_speed == pytest.approx(150 / 1852 * 120, rel=1e-3)


def test_position_jump_is_bad_data_not_an_alert():
    # 90 nm in 30 min is 180 kn: above POSITION_JUMP_KNOTS, so no alert, and the jump is the new reference.
    raised, state = run([(0, 10.0, 10.0, 8.0), (1800, 10.0 + north_nm(90), 10.0, 20.0)])
    assert raised == []
    assert alerts.VesselState(*state.value).last_time_utc == at(1800)


def test_over_limit_speed_consistent_with_the_reported_sog():
    # 20 nm in 30 min = 40 kn: over the 35 kn hot limit, under the 60 kn jump threshold.
    raised, _ = run([(0, 10.0, 10.0, 38.0), (1800, 10.0 + north_nm(20), 10.0, 38.0)])
    assert raised == ["OVER_SPEED_LIMIT"]


def test_over_limit_speed_the_reported_sog_contradicts_is_a_mismatch():
    raised, _ = run([(0, 10.0, 10.0, 12.0), (1800, 10.0 + north_nm(20), 10.0, 12.0)])
    assert raised == ["SPEED_MISMATCH"]


def test_unknown_sog_is_no_speed_change():
    raised, state = run([(0, 10.0, 10.0, 12.0), (60, 10.0, 10.0, 102.3)])
    assert raised == []
    assert alerts.VesselState(*state.value).last_sog is None


def test_out_of_order_ping_keeps_the_reference():
    _, state = run([(100, 10.0, 10.0, 5.0), (0, 10.0, 10.0, 5.0)])
    assert alerts.VesselState(*state.value).last_time_utc == at(100)


def test_gap_alert_on_timeout():
    _, state = run([(0, 10.0, 10.0, 5.0)])
    assert state.timeout_ms == AIS_GAP_MINUTES * 60 * 1000
    timed_out = FakeState(has_timed_out=True, fields=alerts.VesselState._fields)
    timed_out.exists, timed_out.value = True, state.value
    frame = next(alerts.process_vessel((MMSI,), iter([]), timed_out))
    assert frame["alert_type"].tolist() == ["AIS_GAP"]
    assert not timed_out.exists


def test_clean_sog():
    assert alerts.clean_sog(102.2) == 102.2
    assert alerts.clean_sog(102.3) is None
    assert alerts.clean_sog(float("nan")) is None


def test_haversine_in_nautical_miles():
    assert alerts.haversine_nm(10, 10, 11.5, 10.3) == pytest.approx(91.7827, abs=1e-4)
    assert alerts.haversine_nm(0, 0, 1, 0) == pytest.approx(60.04, abs=0.01)
