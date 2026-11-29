"""Silver metadata: flat Bronze ShipStaticData rows -> vessel type category, clean destination, flag,
IMO and draught with their "not available" values as null, quality flags."""
from marineflow.reference import ais
from marineflow.reference.vessel_types import DESTINATION_JUNK, OTHER, VESSEL_TYPES
from marineflow.transforms.bronze.common import SOURCE_SYSTEM
from marineflow.transforms.silver.common import dq_flags, flag_country, lookup

PARTITION_COLS = ("partition_date",)


def bronze_schema():
    """What bronze_metadata publishes to Kafka (only the fields Silver reads)."""
    from pyspark.sql.types import FloatType, IntegerType, StringType, StructField, StructType, TimestampType

    return StructType([
        StructField("MMSI", StringType(), True),
        StructField("ShipName", StringType(), True),
        StructField("Type", IntegerType(), True),
        StructField("ImoNumber", IntegerType(), True),
        StructField("Callsign", StringType(), True),
        StructField("Name", StringType(), True),
        StructField("Destination", StringType(), True),
        StructField("MaximumStaticDraught", FloatType(), True),
        StructField("ingestion_timestamp", TimestampType(), True),
    ])


def _vessel_type(code):
    from pyspark.sql import functions as F

    known = lookup(code, VESSEL_TYPES)
    return F.when(code.isNotNull() & known.isNull(), F.lit(OTHER)).otherwise(known)


def valid_imo(imo):
    """Column version of reference.ais.is_valid_imo."""
    from pyspark.sql import functions as F

    text = imo.cast("string")
    checksum = sum(F.substring(text, i + 1, 1).cast("int") * w for i, w in enumerate(ais.IMO_WEIGHTS))
    pattern = "^[1-9][0-9]{%d}$" % (ais.IMO_DIGITS - 1)
    return F.coalesce(text.rlike(pattern) & ((checksum % 10) == F.substring(text, ais.IMO_DIGITS, 1).cast("int")),
                      F.lit(False))


def _destination(raw):
    from pyspark.sql import functions as F

    clean = F.upper(F.trim(raw))
    return F.when(clean.isin(sorted(DESTINATION_JUNK)), F.lit(None).cast("string")).otherwise(clean)


def to_silver(df, silver_batch_id):
    """Bronze metadata rows -> the Silver vessel_metadata schema, partition column included."""
    from pyspark.sql import functions as F

    imo, draught = F.col("ImoNumber"), F.col("MaximumStaticDraught")
    imo_present = imo.isNotNull() & (imo != 0)
    out = df.filter(F.col("MMSI").isNotNull()).select(
        F.col("MMSI").alias("mmsi"),
        F.coalesce(F.trim(F.col("ShipName")), F.trim(F.col("Name"))).alias("vessel_name"),
        _vessel_type(F.col("Type")).alias("vessel_type_normalized"),
        F.when(valid_imo(imo), imo.cast("string")).alias("imo_number"),
        F.trim(F.col("Callsign")).alias("callsign"),
        _destination(F.col("Destination")).alias("destination_clean"),
        F.when(draught != 0, draught).alias("draught"),
        flag_country(F.col("MMSI")).alias("flag_country"),
        F.lit(SOURCE_SYSTEM).alias("source_system"),
        F.current_timestamp().alias("processing_timestamp"),
        dq_flags([
            (imo_present & ~valid_imo(imo), "invalid_imo"),
            (draught >= ais.DRAUGHT_MAX_METERS, "draught_out_of_range"),
        ]).alias("dq_flags"),
    )
    return out.withColumns({
        "_silver_batch_id": F.lit(silver_batch_id),
        "partition_date": F.to_date(F.col("processing_timestamp")),
    })
