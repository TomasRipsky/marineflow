"""Silver positions: Bronze rows -> semantic names, sentinels as null, enrichment, deltas, quality flags.

Deduplication and the deltas to the previous ping work within the DataFrame they are given: in the
stream that is one micro-batch (the first ping of a vessel in each batch has null deltas), in a
backfill it is the whole range read.
"""
from marineflow.reference import ais, geography
from marineflow.transforms.silver.common import dq_flags, flag_country, lookup, valid_mmsi

PARTITION_COLS = ("partition_date",)

SILVER_COLUMNS = (
    "mmsi", "vessel_name", "flag_country",
    "latitude", "longitude", "ocean_region", "port_name", "port_country", "is_in_port_zone",
    "distance_to_port_km",
    "speed_over_ground", "course_over_ground", "heading", "navigational_status",
    "speed_change_knots", "heading_change_degrees", "seconds_since_prev_ping",
    "event_timestamp", "processing_timestamp",
    "dq_flags",
)
LINEAGE_COLUMNS = (("_source_system", "_source_system"), ("_source_file", "_source_file"),
                   ("_batch_id", "_bronze_batch_id"), ("_pipeline_version", "_pipeline_version"))


def bronze_schema():
    """What bronze_positions publishes to Kafka (the partition columns are left out)."""
    from pyspark.sql.types import (BooleanType, DateType, DoubleType, IntegerType, StringType,
                                   StructField, StructType, TimestampType)

    from marineflow.transforms.bronze.positions import REPORT_FIELDS, landing_schema

    report = landing_schema()["Message"].dataType["PositionReport"].dataType
    return StructType(
        [report[name] for name in REPORT_FIELDS]
        + [StructField(name, StringType(), True) for name in ("MMSI", "MMSI_String", "ShipName")]
        + [StructField("time_utc", TimestampType(), True),
           StructField("ingestion_timestamp", TimestampType(), True),
           StructField("_source_system", StringType(), True),
           StructField("_batch_id", StringType(), True),
           StructField("_pipeline_version", StringType(), True),
           StructField("_ingestion_date", DateType(), True),
           StructField("_source_file", StringType(), True)]
    )


def _navigational_status(code):
    from pyspark.sql import functions as F

    known = lookup(code, ais.NAV_STATUS)
    return F.when(code.isNotNull() & known.isNull(),
                  F.concat(F.lit("unknown_"), code.cast("string"))).otherwise(known)


def rename_fields(df):
    """Raw Bronze names -> Silver names; AIS "not available" values become null."""
    from pyspark.sql import functions as F

    return df.withColumns({
        "mmsi": F.col("MMSI"),
        "vessel_name": F.trim(F.col("ShipName")),
        "latitude": F.col("Latitude"),
        "longitude": F.col("Longitude"),
        "speed_over_ground": F.when(F.col("Sog") < ais.SOG_NOT_AVAILABLE, F.col("Sog")),
        "course_over_ground": F.when(F.col("Cog") < ais.COG_NOT_AVAILABLE, F.col("Cog")),
        "heading": F.when(F.col("TrueHeading") != ais.HEADING_NOT_AVAILABLE, F.col("TrueHeading")),
        "navigational_status": _navigational_status(F.col("NavigationalStatus")),
        "flag_country": flag_country(F.col("MMSI")),
        "event_timestamp": F.col("time_utc"),
    })


def deduplicate(df):
    """One row per (mmsi, event_timestamp): the most recently ingested."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    window = Window.partitionBy("mmsi", "event_timestamp").orderBy(F.col("ingestion_timestamp").desc())
    return df.withColumn("_row_num", F.row_number().over(window)).filter("_row_num = 1").drop("_row_num")


def _ocean_region():
    from pyspark.sql import functions as F

    expr = F.lit(geography.OPEN_OCEAN)
    # Each when() wraps the previous one, so the last built is evaluated first: reversed() makes
    # the first box in the list win.
    for lat_min, lat_max, lon_min, lon_max, region in reversed(geography.OCEAN_REGIONS):
        inside = F.col("latitude").between(lat_min, lat_max) & F.col("longitude").between(lon_min, lon_max)
        expr = F.when(inside, region).otherwise(expr)
    return expr


def enrich_geospatial(df):
    """Ocean region, the port zone a position is in (if any) and an approximate distance to that port.

    Where two port zones overlap, the port listed last in MAJOR_PORTS wins.
    """
    from pyspark.sql import functions as F

    port = country = port_lat = port_lon = F.lit(None)
    in_port = F.lit(False)
    for lat, lon, half_side, name, port_cc in geography.MAJOR_PORTS:
        near = (F.abs(F.col("latitude") - lat) <= half_side) & (F.abs(F.col("longitude") - lon) <= half_side)
        port = F.when(near, name).otherwise(port)
        country = F.when(near, port_cc).otherwise(country)
        port_lat = F.when(near, F.lit(lat)).otherwise(port_lat)
        port_lon = F.when(near, F.lit(lon)).otherwise(port_lon)
        in_port = in_port | near

    km = geography.KM_PER_DEGREE
    distance = F.sqrt(F.pow((F.col("latitude") - port_lat) * km, 2) + F.pow((F.col("longitude") - port_lon) * km, 2))
    return df.withColumns({
        "ocean_region": _ocean_region(),
        "port_name": port.cast("string"),
        "port_country": country.cast("string"),
        "is_in_port_zone": in_port,
        "distance_to_port_km": distance.cast("double"),
    })


def movement_deltas(df):
    """Change against the previous ping of the same vessel: SOG difference, smallest heading angle
    (0-180, so 359 -> 1 is 2 degrees) and seconds elapsed."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    previous = Window.partitionBy("mmsi").orderBy("event_timestamp")
    heading_diff = F.abs(F.col("heading").cast("double") - F.lag("heading").over(previous).cast("double"))
    elapsed = (F.col("event_timestamp").cast("long") - F.lag("event_timestamp").over(previous).cast("long"))
    return df.withColumns({
        "speed_change_knots": F.abs(F.col("speed_over_ground") - F.lag("speed_over_ground").over(previous)),
        "heading_change_degrees": F.least(heading_diff, 360.0 - heading_diff),
        "seconds_since_prev_ping": elapsed,
    })


def quality_flags(df):
    """dq_flags: rows are kept, the flags say what is wrong with them."""
    from pyspark.sql import functions as F

    mmsi = F.col("mmsi")
    return df.withColumn("dq_flags", dq_flags([
        ((F.col("latitude") == 0) & (F.col("longitude") == 0), "null_island"),
        (~valid_mmsi(mmsi), "invalid_mmsi"),
        (F.col("speed_over_ground") > ais.IMPLAUSIBLE_SOG_KNOTS, "implausible_sog"),
        (valid_mmsi(mmsi) & F.col("flag_country").isNull(), "unknown_flag"),
    ]))


def _lineage(cols):
    from pyspark.sql import functions as F

    return [(F.col(source) if source in cols else F.lit(None).cast("string")).alias(target)
            for source, target in LINEAGE_COLUMNS]


def to_silver(df, silver_batch_id):
    """Bronze rows -> the Silver vessel_positions schema, partition column included."""
    from pyspark.sql import functions as F

    df = quality_flags(movement_deltas(enrich_geospatial(deduplicate(rename_fields(df)))))
    df = df.withColumn("processing_timestamp", F.current_timestamp())
    return df.select(*SILVER_COLUMNS, *_lineage(df.columns),
                     F.lit(silver_batch_id).alias("_silver_batch_id"),
                     F.to_date("event_timestamp").alias("partition_date"))
