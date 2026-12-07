"""Hot path: per-vessel early warnings on speed and silence (applyInPandasWithState callback).

Each vessel keeps one reference ping in its state. A new ping is compared with it only when they
are at least MIN_PING_INTERVAL_SECONDS apart; closer pings leave the reference in place, so a
vessel that reports every few seconds is still measured over a meaningful interval. Displacements
under MIN_JUMP_DISTANCE_M are GPS jitter (no speed). A calculated speed above POSITION_JUMP_KNOTS is
a position jump, which is bad data: it raises nothing, and the new ping becomes the reference.

Alerts, named like their gold counterparts in vessel_speed_anomalies:
- SPEED_MISMATCH: calculated speed over the hot path limit, and the reported SOG disagrees with it by at
  least SUDDEN_SPEED_CHANGE_KNOTS.
- OVER_SPEED_LIMIT: calculated speed over the limit, consistent with the reported SOG.
- SUDDEN_SPEED_CHANGE: the reported SOG changed by at least SUDDEN_SPEED_CHANGE_KNOTS and the calculated
  speed of the previous interval changed as much. A reported jump the track does not confirm is a
  transponder reading error and raises nothing. A confirmed change is only a candidate: it is raised on
  the next measured interval, and only if that interval holds it (reported SOG still within
  SUDDEN_SPEED_CHANGE_KNOTS of the new value, calculated speed still that far from the speed before).
  Over 30 s intervals 100-200 m of GPS noise moves the calculated speed by 6-13 kn, so one SOG glitch
  plus noise used to pass (live run 2026-11-30: 148 of 153 alerts in 15 min).
- AIS_GAP: no ping for AIS_GAP_MINUTES, raised by the state timeout without waiting for the vessel to
  reappear.

Speed alerts are rate-limited: a vessel raises a type again only HOT_ALERT_COOLDOWN_MINUTES (ping time)
after it last raised it.
"""
import math
from collections import namedtuple

from marineflow.reference import ais
from marineflow.reference.detection import (AIS_GAP_MINUTES, HOT_ALERT_COOLDOWN_MINUTES, HOT_MAX_SPEED_KNOTS,
                                            MIN_JUMP_DISTANCE_M, MIN_PING_INTERVAL_SECONDS,
                                            POSITION_JUMP_KNOTS, SUDDEN_SPEED_CHANGE_KNOTS)

EARTH_RADIUS_KM = 6371.0
KM_PER_NM = 1.852
GAP_TIMEOUT_MS = AIS_GAP_MINUTES * 60 * 1000

OUTPUT_FIELDS = ("mmsi", "alert_type", "severity", "description", "latitude", "longitude", "detected_at")

# Spark hands the state back as a plain tuple in state_schema() order. pending_* hold a candidate
# SUDDEN_SPEED_CHANGE (the new SOG, the calculated speed before the change); last_alert_* the cooldown.
VesselState = namedtuple("VesselState", ["last_lat", "last_lon", "last_sog", "last_calc_speed", "last_time_utc",
                                         "pending_sog", "pending_base_calc", "last_alert_type",
                                         "last_alert_time_utc"])
_STRING_STATE_FIELDS = ("last_time_utc", "last_alert_type", "last_alert_time_utc")


def source_schema():
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    return StructType([
        StructField("MMSI", StringType(), True),
        StructField("Latitude", DoubleType(), True),
        StructField("Longitude", DoubleType(), True),
        StructField("Sog", DoubleType(), True),
        StructField("time_utc", StringType(), True),
    ])


def state_schema():
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    return StructType([StructField(name, StringType() if name in _STRING_STATE_FIELDS else DoubleType(), True)
                       for name in VesselState._fields])


def output_schema():
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    return StructType([StructField(name, DoubleType() if name in ("latitude", "longitude") else StringType(), True)
                       for name in OUTPUT_FIELDS])


def haversine_nm(lat1, lon1, lat2, lon2):
    """Great-circle distance in nautical miles."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi, dlambda = math.radians(lat2 - lat1), math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlambda / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(a)) / KM_PER_NM


def _num(value):
    """None for a missing double (Spark may hand back NaN)."""
    return None if value is None or value != value else value


def clean_sog(value):
    """Reported SOG in knots, or None when missing (NaN in pandas) or the AIS "not available" value."""
    if value is None or value != value or value >= ais.SOG_NOT_AVAILABLE:
        return None
    return float(value)


def classify(calc_speed, sog, speed_change, prev_calc_speed):
    """Alert type for a measured interval, or None."""
    if calc_speed > HOT_MAX_SPEED_KNOTS:
        mismatch = sog is not None and abs(calc_speed - sog) >= SUDDEN_SPEED_CHANGE_KNOTS
        return "SPEED_MISMATCH" if mismatch else "OVER_SPEED_LIMIT"
    confirmed = prev_calc_speed is not None and abs(calc_speed - prev_calc_speed) >= SUDDEN_SPEED_CHANGE_KNOTS
    if speed_change >= SUDDEN_SPEED_CHANGE_KNOTS and confirmed:
        return "SUDDEN_SPEED_CHANGE"
    return None


Measurement = namedtuple("Measurement", ["alert_type", "replaces_reference", "calc_speed", "speed_change"])
UNMEASURED = Measurement(None, False, 0.0, 0.0)


def compare(prev, lat, lon, sog, seconds):
    """Measure a ping taken `seconds` after the reference ping prev."""
    if seconds < MIN_PING_INTERVAL_SECONDS:
        return UNMEASURED
    distance_nm = haversine_nm(prev.last_lat, prev.last_lon, lat, lon)
    jitter = distance_nm * KM_PER_NM * 1000 < MIN_JUMP_DISTANCE_M
    calc_speed = 0.0 if jitter else distance_nm / (seconds / 3600.0)
    if calc_speed > POSITION_JUMP_KNOTS:
        return Measurement(None, True, calc_speed, 0.0)
    # An unknown SOG on either side is no evidence of a speed change.
    speed_change = abs(sog - prev.last_sog) if sog is not None and prev.last_sog is not None else 0.0
    prev_calc_speed = _num(prev.last_calc_speed)
    return Measurement(classify(calc_speed, sog, speed_change, prev_calc_speed), True, calc_speed, speed_change)


def settle(prev, measured, sog):
    """(alert to raise or None, pending_sog, pending_base_calc) after a measured interval."""
    if measured.calc_speed > POSITION_JUMP_KNOTS:
        return None, None, None  # bad data: drops any candidate
    if measured.alert_type == "SUDDEN_SPEED_CHANGE":
        return None, sog, _num(prev.last_calc_speed)  # a candidate, raised only if the next interval holds it
    pending_sog, pending_base = _num(prev.pending_sog), _num(prev.pending_base_calc)
    if measured.alert_type is None and pending_sog is not None and pending_base is not None and sog is not None:
        change = abs(measured.calc_speed - pending_base)
        if abs(sog - pending_sog) < SUDDEN_SPEED_CHANGE_KNOTS and change >= SUDDEN_SPEED_CHANGE_KNOTS:
            return Measurement("SUDDEN_SPEED_CHANGE", True, measured.calc_speed, change), None, None
    alert = measured if measured.alert_type else None
    return alert, None, None


def cooling_down(prev, alert_type, current):
    """True when this vessel raised alert_type less than HOT_ALERT_COOLDOWN_MINUTES (ping time) ago."""
    import pandas as pd

    if prev.last_alert_type != alert_type or not prev.last_alert_time_utc:
        return False
    elapsed = (current - pd.Timestamp(prev.last_alert_time_utc)).total_seconds()
    return 0 <= elapsed < HOT_ALERT_COOLDOWN_MINUTES * 60


def _alert(mmsi, alert_type, severity, description, lat, lon, now_iso):
    return {"mmsi": mmsi, "alert_type": alert_type, "severity": severity, "description": description,
            "latitude": lat, "longitude": lon, "detected_at": now_iso}


def _gap_alert(mmsi, prev, now_iso):
    description = "No messages for >{} min — last seen at {}".format(AIS_GAP_MINUTES, prev.last_time_utc)
    return _alert(mmsi, "AIS_GAP", "medium", description, prev.last_lat, prev.last_lon, now_iso)


def _speed_alert(mmsi, measured, lat, lon, sog, now_iso):
    description = "calculated_speed={:.1f}kn reported_sog={}kn speed_change={:.1f}kn".format(
        measured.calc_speed, sog, measured.speed_change)
    severity = "medium" if measured.alert_type == "SUDDEN_SPEED_CHANGE" else "high"
    return _alert(mmsi, measured.alert_type, severity, description, lat, lon, now_iso)


def _frame(alerts):
    import pandas as pd

    return pd.DataFrame(alerts, columns=list(OUTPUT_FIELDS))


def process_vessel(key, pdf_iter, state):
    """One call per MMSI per micro-batch, plus one per timed-out MMSI (with no rows)."""
    import pandas as pd

    (mmsi,) = key
    now_iso = pd.Timestamp.now("UTC").isoformat()

    if state.hasTimedOut:
        alerts = [_gap_alert(mmsi, VesselState(*state.get), now_iso)] if state.exists else []
        state.remove()
        return iter([_frame(alerts)])

    alerts = []
    for pdf in pdf_iter:
        for row in pdf.itertuples(index=False):
            lat, lon, sog, ts = row.Latitude, row.Longitude, clean_sog(row.Sog), row.time_utc
            if pd.isna(lat) or pd.isna(lon) or ts is None:
                continue
            try:
                current = pd.Timestamp(ts)
            except (ValueError, TypeError):
                continue
            if not state.exists:
                state.update(VesselState(lat, lon, sog, None, ts, None, None, None, None))
                continue
            prev = VesselState(*state.get)
            seconds = (current - pd.Timestamp(prev.last_time_utc)).total_seconds()
            measured = compare(prev, lat, lon, sog, seconds)
            if not measured.replaces_reference:
                continue
            alert, pending_sog, pending_base = settle(prev, measured, sog)
            last_type, last_time = prev.last_alert_type, prev.last_alert_time_utc
            if alert and not cooling_down(prev, alert.alert_type, current):
                alerts.append(_speed_alert(mmsi, alert, lat, lon, sog, now_iso))
                last_type, last_time = alert.alert_type, ts
            calc_speed = measured.calc_speed if measured.calc_speed <= POSITION_JUMP_KNOTS else None
            state.update(VesselState(lat, lon, sog, calc_speed, ts, pending_sog, pending_base, last_type, last_time))

    if state.exists:
        state.setTimeoutDuration(GAP_TIMEOUT_MS)
    return iter([_frame(alerts)])
