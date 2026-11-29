"""Bronze metadata: raw ShipStaticData JSON -> flat rows with the original field names.

Rows that are not ShipStaticData or have no MMSI are kept apart with the reason.
"""
from marineflow.transforms.bronze.common import REJECT_REASON, SOURCE_SYSTEM, first_reason, split_rejects

MESSAGE_TYPE = "ShipStaticData"
STATIC_FIELDS = ("Type", "ImoNumber", "Callsign", "Name", "Destination", "MaximumStaticDraught")
PARTITION_COLS = ("partition_date",)
_MESSAGE_TYPE_COL = "_message_type"


def landing_schema():
    from pyspark.sql.types import FloatType, IntegerType, LongType, StringType, StructField, StructType

    ship_static = StructType([
        StructField("UserID", IntegerType(), True),
        StructField("Type", IntegerType(), True),
        StructField("ImoNumber", IntegerType(), True),
        StructField("Callsign", StringType(), True),
        StructField("Name", StringType(), True),
        StructField("Destination", StringType(), True),
        StructField("MaximumStaticDraught", FloatType(), True),
    ])
    return StructType([
        StructField("Message", StructType([StructField("ShipStaticData", ship_static, True)]), True),
        StructField("MessageType", StringType(), True),
        StructField("MetaData", StructType([
            StructField("MMSI", LongType(), True),
            StructField("ShipName", StringType(), True),
        ]), True),
    ])


def _select_fields(df):
    from pyspark.sql import functions as F

    return df.select(
        F.col("MetaData.MMSI").cast("string").alias("MMSI"),
        F.col("MetaData.ShipName").alias("ShipName"),
        *[F.col("Message.ShipStaticData." + name).alias(name) for name in STATIC_FIELDS],
        F.col("MessageType").alias(_MESSAGE_TYPE_COL),
    )


def _add_lineage(df, batch_id, pipeline_version):
    from pyspark.sql import functions as F

    return df.withColumns({
        "ingestion_timestamp": F.current_timestamp(),
        "_source_system": F.lit(SOURCE_SYSTEM),
        "_batch_id": F.lit(batch_id),
        "_pipeline_version": F.lit(pipeline_version),
        "partition_date": F.current_date(),
    })


def _reject_reason():
    from pyspark.sql import functions as F

    return first_reason([
        (~F.col(_MESSAGE_TYPE_COL).eqNullSafe(MESSAGE_TYPE), "wrong_message_type"),
        (F.col("MMSI").isNull(), "missing_mmsi"),
    ])


def to_bronze(df, batch_id, pipeline_version):
    """(accepted, rejected); rejected rows carry _reject_reason."""
    rows = _select_fields(df).withColumn(REJECT_REASON, _reject_reason()).drop(_MESSAGE_TYPE_COL)
    rows = _add_lineage(rows, batch_id, pipeline_version)
    accepted, rejected = split_rejects(rows)
    return accepted, rejected.select(*accepted.columns, REJECT_REASON)
