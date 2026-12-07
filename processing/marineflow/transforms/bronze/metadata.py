"""Bronze metadata: raw static-data JSON -> flat rows with the original field names.

Class A `ShipStaticData` and Class B `StaticDataReport` land in the same columns. A StaticDataReport comes
in two separate messages: part A (`PartNumber` false) carries only the name (`ReportA.Name` -> `Name`),
part B (`PartNumber` true) the ship type and call sign (`ReportB.ShipType` -> `Type`, `ReportB.CallSign`
-> `Callsign`); dbt staging combines the parts per vessel. `MessageType`, `PartNumber` and the AIS message
time `time_utc` are kept. Rows of another message type or without an MMSI are kept apart with the reason.
"""
from marineflow.transforms.bronze.common import REJECT_REASON, SOURCE_SYSTEM, first_reason, split_rejects

MESSAGE_TYPE = "ShipStaticData"
CLASS_B_MESSAGE_TYPE = "StaticDataReport"
MESSAGE_TYPES = (MESSAGE_TYPE, CLASS_B_MESSAGE_TYPE)
STATIC_FIELDS = ("Type", "ImoNumber", "Callsign", "Name", "Destination", "MaximumStaticDraught")
PARTITION_COLS = ("partition_date",)
_MESSAGE_TYPE_COL = "_message_type"


def landing_schema():
    from pyspark.sql.types import (BooleanType, FloatType, IntegerType, LongType, StringType, StructField,
                                   StructType)

    ship_static = StructType([
        StructField("UserID", IntegerType(), True),
        StructField("Type", IntegerType(), True),
        StructField("ImoNumber", IntegerType(), True),
        StructField("Callsign", StringType(), True),
        StructField("Name", StringType(), True),
        StructField("Destination", StringType(), True),
        StructField("MaximumStaticDraught", FloatType(), True),
    ])
    static_report = StructType([
        StructField("UserID", IntegerType(), True),
        StructField("PartNumber", BooleanType(), True),
        StructField("ReportA", StructType([StructField("Name", StringType(), True)]), True),
        StructField("ReportB", StructType([
            StructField("ShipType", IntegerType(), True),
            StructField("CallSign", StringType(), True),
        ]), True),
    ])
    return StructType([
        StructField("Message", StructType([
            StructField(MESSAGE_TYPE, ship_static, True),
            StructField(CLASS_B_MESSAGE_TYPE, static_report, True),
        ]), True),
        StructField("MessageType", StringType(), True),
        StructField("MetaData", StructType([
            StructField("MMSI", LongType(), True),
            StructField("ShipName", StringType(), True),
            StructField("time_utc", StringType(), True),
        ]), True),
    ])


def _select_fields(df):
    from pyspark.sql import functions as F

    # aisstream.io sends both ReportA and ReportB in every StaticDataReport, the other part zero-filled,
    # so each field is taken only from the part PartNumber names (false = part A, true = part B).
    part = F.col("Message.StaticDataReport.PartNumber")
    class_b = {"Type": (part, "Message.StaticDataReport.ReportB.ShipType"),
               "Callsign": (part, "Message.StaticDataReport.ReportB.CallSign"),
               "Name": (~part, "Message.StaticDataReport.ReportA.Name")}

    def field(name):
        static = F.col("Message.ShipStaticData." + name)
        if name not in class_b:
            return static.alias(name)
        condition, source = class_b[name]
        return F.coalesce(static, F.when(condition, F.col(source))).alias(name)

    return df.select(
        F.col("MetaData.MMSI").cast("string").alias("MMSI"),
        F.col("MetaData.ShipName").alias("ShipName"),
        *[field(name) for name in STATIC_FIELDS],
        F.col("MessageType").alias("MessageType"),
        F.col("Message.StaticDataReport.PartNumber").alias("PartNumber"),
        F.to_timestamp(F.col("MetaData.time_utc")).alias("time_utc"),
    ).withColumn(_MESSAGE_TYPE_COL, F.col("MessageType"))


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
        (~F.coalesce(F.col(_MESSAGE_TYPE_COL).isin(*MESSAGE_TYPES), F.lit(False)), "wrong_message_type"),
        (F.col("MMSI").isNull(), "missing_mmsi"),
    ])


def to_bronze(df, batch_id, pipeline_version):
    """(accepted, rejected); rejected rows carry _reject_reason."""
    rows = _select_fields(df).withColumn(REJECT_REASON, _reject_reason()).drop(_MESSAGE_TYPE_COL)
    rows = _add_lineage(rows, batch_id, pipeline_version)
    accepted, rejected = split_rejects(rows)
    return accepted, rejected.select(*accepted.columns, REJECT_REASON)
