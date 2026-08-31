from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# Mirrors the JSON shape produced by producer/ais_producer.py exactly.
ais_schema = StructType(
    [
        StructField("mmsi", StringType()),
        StructField("vessel_name", StringType()),
        StructField("zone", StringType()),
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
        StructField("speed_knots", DoubleType()),
        StructField("course_degrees", DoubleType()),
        StructField("nav_status", StringType()),
        StructField("message_timestamp", StringType()),
    ]
)
