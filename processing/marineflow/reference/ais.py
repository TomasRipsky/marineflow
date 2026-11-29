"""AIS field conventions (ITU-R M.1371): "not available" sentinels, status codes, IMO numbers."""

SOG_NOT_AVAILABLE = 102.3
COG_NOT_AVAILABLE = 360.0
HEADING_NOT_AVAILABLE = 511

# Speeds above this are reported by no real vessel; Silver flags them, it does not drop them.
IMPLAUSIBLE_SOG_KNOTS = 60.0

# The draught field tops out at 25.5 m, which means "25.5 m or more", not a measurement.
DRAUGHT_MAX_METERS = 25.5

# Reserved codes 9, 10 and 13 are left out: Silver labels them "unknown_<code>".
NAV_STATUS = {
    0: "under_way_engine",
    1: "at_anchor",
    2: "not_under_command",
    3: "restricted_manoeuvrability",
    4: "constrained_by_draught",
    5: "moored",
    6: "aground",
    7: "engaged_in_fishing",
    8: "under_way_sailing",
    11: "towing_astern",
    12: "pushing_or_towing_alongside",
    14: "ais_sart_active",
    15: "undefined",
}

IMO_DIGITS = 7
IMO_WEIGHTS = (7, 6, 5, 4, 3, 2)


def is_valid_imo(imo):
    """A seven-digit IMO number whose last digit is the check digit of the first six."""
    text = str(imo)
    if len(text) != IMO_DIGITS or not text.isdigit() or text[0] == "0":
        return False
    checksum = sum(int(d) * w for d, w in zip(text, IMO_WEIGHTS))
    return checksum % 10 == int(text[-1])
