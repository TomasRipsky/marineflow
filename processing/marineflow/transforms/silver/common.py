"""Column expressions both Silver transforms share, so positions and metadata never disagree."""
from itertools import chain

from marineflow.reference.flags import MID_MAX, MID_MIN, MID_TO_FLAG, MMSI_DIGITS


def lookup(col, mapping):
    """mapping[col] as a column (null when the key is missing)."""
    from pyspark.sql import functions as F

    return F.create_map(*[F.lit(v) for v in chain.from_iterable(mapping.items())])[col]


def mid(mmsi_col):
    from pyspark.sql import functions as F

    return F.substring(mmsi_col, 1, 3)


def valid_mmsi(mmsi_col):
    """Nine digits and a MID in the ship station range; null-safe (false for a null MMSI)."""
    from pyspark.sql import functions as F

    pattern = "^[0-9]{%d}$" % MMSI_DIGITS
    return F.coalesce(mmsi_col.rlike(pattern) & mid(mmsi_col).cast("int").between(MID_MIN, MID_MAX),
                      F.lit(False))


def flag_country(mmsi_col):
    """ISO flag of a valid MMSI from the ITU MID table; null for an invalid MMSI or an unknown MID."""
    from pyspark.sql import functions as F

    return F.when(valid_mmsi(mmsi_col), lookup(mid(mmsi_col), MID_TO_FLAG))


def dq_flags(rules):
    """Array with the name of every (condition, flag) that holds; empty when none does."""
    from pyspark.sql import functions as F

    flags = F.array(*[F.when(condition, F.lit(name)) for condition, name in rules])
    return F.filter(flags, lambda flag: flag.isNotNull())
