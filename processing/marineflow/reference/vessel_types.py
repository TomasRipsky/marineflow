"""AIS ship type code -> normalised vessel category (ITU-R M.1371-5, Table 20).

Every category needs a speed limit in the dbt speed anomaly model, an entry in the accepted_values
test of the vessel_metadata source, and a column (or the other_vessels catch-all) in port_traffic.
Non-null codes not listed (1-19 and the reserved 38-39) fall back to OTHER.
"""

OTHER = "other"

VESSEL_TYPES = {
    0: "unknown",
    **dict.fromkeys(range(20, 30), "wing_in_ground"),
    30: "fishing",
    **dict.fromkeys((31, 32), "tug"),                    # towing (32: large tow)
    **dict.fromkeys((33, 34, 35), "special_craft"),      # dredging/underwater ops, diving ops, military ops
    **dict.fromkeys((36, 37), "sailing_or_pleasure"),
    **dict.fromkeys(range(40, 50), "high_speed_craft"),
    **dict.fromkeys(range(50, 60), "special_craft"),     # pilot, SAR, port tender, law enforcement, medical, ...
    52: "tug",                                           # overrides the range above
    **dict.fromkeys(range(60, 70), "passenger"),
    **dict.fromkeys(range(70, 80), "cargo"),
    **dict.fromkeys(range(80, 90), "tanker"),
    **dict.fromkeys(range(90, 100), OTHER),
}

DESTINATION_JUNK = frozenset({
    "", "NULL", "NONE", "N/A", "NA", "NIL", "UNKNOWN",
    "?", ".", "0", "00", "000", "TBD", "TBA",
})
