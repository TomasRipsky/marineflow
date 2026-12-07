"""Bronze positions: raw aisstream.io position reports -> flat rows with the original field names.

Class A `PositionReport` and Class B `StandardClassBPositionReport` / `ExtendedClassBPositionReport` all
land in the same columns (the names are the same in the three messages; a field a message does not carry,
such as NavigationalStatus in Class B, is null). The raw message type is kept in `MessageType`.

Bronze only rejects what cannot be real (no MMSI, no position, coordinates off the globe or the AIS
"not available" 91/181, an unparseable time) and keeps those rows apart with the reason.
"""
from marineflow.transforms.bronze.common import REJECT_REASON, SOURCE_SYSTEM, first_reason, split_rejects

MESSAGE_TYPE = "PositionReport"
CLASS_B_MESSAGE_TYPES = ("StandardClassBPositionReport", "ExtendedClassBPositionReport")
MESSAGE_TYPES = (MESSAGE_TYPE,) + CLASS_B_MESSAGE_TYPES
# Fields of REPORT_FIELDS that the Class B reports carry (aisstream.io message models).
CLASS_B_FIELDS = (
    "Cog", "Latitude", "Longitude", "MessageID", "PositionAccuracy", "Raim", "RepeatIndicator", "Sog",
    "Timestamp", "TrueHeading", "UserID", "Valid",
)
CLASS_B_EXTRA_FIELDS = {"StandardClassBPositionReport": ("CommunicationState",), "ExtendedClassBPositionReport": ()}
LAT_NOT_AVAILABLE, LON_NOT_AVAILABLE = 91.0, 181.0

REPORT_FIELDS = (
    "Cog", "CommunicationState", "Latitude", "Longitude", "MessageID", "NavigationalStatus",
    "PositionAccuracy", "Raim", "RateOfTurn", "RepeatIndicator", "Sog", "Spare",
    "SpecialManoeuvreIndicator", "Timestamp", "TrueHeading", "UserID", "Valid",
)
PARTITION_COLS = ("partition_date", "partition_hour")
REJECT_PARTITION_COLS = ("partition_date",)
_MESSAGE_TYPE_COL = "_message_type"


def landing_schema():
    """The raw aisstream.io message, published to Kafka as-is by the producer."""
    from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, LongType, StringType,
                                   StructField, StructType)

    types = {"Cog": DoubleType(), "Latitude": DoubleType(), "Longitude": DoubleType(), "Sog": DoubleType(),
             "PositionAccuracy": BooleanType(), "Raim": BooleanType(), "Valid": BooleanType()}
    def report(names):
        return StructType([StructField(name, types.get(name, IntegerType()), True) for name in names])

    class_b = [StructField(name, report(CLASS_B_FIELDS + CLASS_B_EXTRA_FIELDS[name]), True)
               for name in CLASS_B_MESSAGE_TYPES]
    return StructType([
        StructField("Message", StructType([StructField(MESSAGE_TYPE, report(REPORT_FIELDS), True)] + class_b),
                    True),
        StructField("MessageType", StringType(), True),
        StructField("MetaData", StructType([
            StructField("MMSI", LongType(), True),
            StructField("MMSI_String", LongType(), True),
            StructField("ShipName", StringType(), True),
            StructField("time_utc", StringType(), True),
            StructField("latitude", DoubleType(), True),
            StructField("longitude", DoubleType(), True),
        ]), True),
    ])


def _select_fields(df):
    from pyspark.sql import functions as F

    def field(name):
        sources = [F.col("Message.{}.{}".format(MESSAGE_TYPE, name))]
        sources += [F.col("Message.{}.{}".format(kind, name)) for kind in CLASS_B_MESSAGE_TYPES
                    if name in CLASS_B_FIELDS + CLASS_B_EXTRA_FIELDS[kind]]
        return (F.coalesce(*sources) if len(sources) > 1 else sources[0]).alias(name)

    return df.select(
        *[field(name) for name in REPORT_FIELDS],
        F.col("MetaData.MMSI").cast("string").alias("MMSI"),
        F.col("MetaData.MMSI_String").cast("string").alias("MMSI_String"),
        F.col("MetaData.ShipName").alias("ShipName"),
        F.col("MetaData.time_utc").alias("time_utc"),
        F.col("MessageType").alias("MessageType"),
        F.lit(SOURCE_SYSTEM).alias("_source_system"),
    ).withColumn(_MESSAGE_TYPE_COL, F.col("MessageType"))


def _add_partition_and_lineage(df, batch_id, pipeline_version, source_file):
    from pyspark.sql import functions as F

    df = df.withColumns({
        "time_utc": F.to_timestamp(F.col("time_utc")),
        "ingestion_timestamp": F.current_timestamp(),
        "partition_date": F.to_date(F.col("time_utc")),
        "partition_hour": F.hour(F.col("time_utc")),
    })
    return df.withColumns({
        "_batch_id": F.lit(batch_id),
        "_pipeline_version": F.lit(pipeline_version),
        "_ingestion_date": F.to_date(F.col("ingestion_timestamp")),
        "_source_file": F.lit(source_file),
    })


def _reject_reason():
    from pyspark.sql import functions as F

    lat, lon = F.col("Latitude"), F.col("Longitude")
    return first_reason([
        (~F.coalesce(F.col(_MESSAGE_TYPE_COL).isin(*MESSAGE_TYPES), F.lit(False)), "wrong_message_type"),
        (F.col("MMSI").isNull(), "missing_mmsi"),
        (lat.isNull() | lon.isNull(), "missing_position"),
        ((lat == LAT_NOT_AVAILABLE) | (lon == LON_NOT_AVAILABLE), "position_not_available"),
        (~lat.between(-90, 90) | ~lon.between(-180, 180), "position_out_of_range"),
        (F.col("partition_date").isNull() | F.col("partition_hour").isNull(), "invalid_timestamp"),
    ])


def to_bronze(df, batch_id, pipeline_version, source_file):
    """(accepted, rejected). Rejected rows carry _reject_reason and are partitioned by the date of
    their event, or of their ingestion when the event time could not be read."""
    from pyspark.sql import functions as F

    rows = _add_partition_and_lineage(_select_fields(df), batch_id, pipeline_version, source_file)
    rows = rows.withColumn(REJECT_REASON, _reject_reason()).drop(_MESSAGE_TYPE_COL)
    accepted, rejected = split_rejects(rows)
    rejected = rejected.withColumn("partition_date", F.coalesce("partition_date", "_ingestion_date"))
    return accepted, rejected
