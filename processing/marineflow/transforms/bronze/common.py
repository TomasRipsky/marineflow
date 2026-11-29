"""Pieces both Bronze transforms share: the source system name and the reject split."""

SOURCE_SYSTEM = "aisstream_live"
REJECT_REASON = "_reject_reason"


def first_reason(rules):
    """Column with the name of the first (condition, reason) that holds, null when none does."""
    from pyspark.sql import functions as F

    expr = F.lit(None).cast("string")
    for condition, reason in reversed(rules):
        expr = F.when(condition, reason).otherwise(expr)
    return expr


def split_rejects(df):
    """(accepted rows without the reason column, rejected rows with it)."""
    from pyspark.sql import functions as F

    accepted = df.filter(F.col(REJECT_REASON).isNull()).drop(REJECT_REASON)
    rejected = df.filter(F.col(REJECT_REASON).isNotNull())
    return accepted, rejected
