"""Detection thresholds.

The first block is shared with gold: dbt declares the same names, in lower case, under `vars:` in
transformation/dbt/dbt_project.yml, and a test keeps both sides equal. The second block is used
only by the hot path.
"""

MIN_PING_INTERVAL_SECONDS = 30      # calculated speed only between pings at least this far apart
MIN_JUMP_DISTANCE_M = 100           # below this, a displacement is GPS jitter
POSITION_JUMP_KNOTS = 60            # a calculated speed above this is bad data, not vessel behaviour
AIS_GAP_MINUTES = 120               # silence that opens an AIS gap
LOITER_MIN_SOG = 0.1
LOITER_MAX_SOG = 4.0
LOITER_MIN_MINUTES = 180
LOITER_SESSION_BREAK_MINUTES = 60
SUDDEN_SPEED_CHANGE_KNOTS = 10

SHARED_WITH_DBT = (
    "MIN_PING_INTERVAL_SECONDS", "MIN_JUMP_DISTANCE_M", "POSITION_JUMP_KNOTS", "AIS_GAP_MINUTES",
    "LOITER_MIN_SOG", "LOITER_MAX_SOG", "LOITER_MIN_MINUTES", "LOITER_SESSION_BREAK_MINUTES",
    "SUDDEN_SPEED_CHANGE_KNOTS",
)

# Hot path only: one global limit, because the hot path has no vessel type to look a limit up by.
HOT_MAX_SPEED_KNOTS = 35.0
HOT_SPOOFING_SPEED_CHANGE_KNOTS = 5.0   # an over-limit speed together with this SOG change -> GPS_SPOOFING
