"""Bronze schemas for the NYC TLC sources.

Column names are lower-cased: TLC has changed the casing between years (Airport_fee vs
airport_fee). Types are the widest seen across months, so every file can be cast to them.
"""

from pyspark.sql.types import (
    DataType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


def _schema(*fields: tuple[str, DataType]) -> StructType:
    return StructType([StructField(name, dtype, True) for name, dtype in fields])


_MONEY = [
    ("fare_amount", DoubleType()),
    ("extra", DoubleType()),
    ("mta_tax", DoubleType()),
    ("tip_amount", DoubleType()),
    ("tolls_amount", DoubleType()),
    ("improvement_surcharge", DoubleType()),
    ("total_amount", DoubleType()),
    ("congestion_surcharge", DoubleType()),
    ("cbd_congestion_fee", DoubleType()),
]

YELLOW_BRONZE = _schema(
    ("vendorid", IntegerType()),
    ("tpep_pickup_datetime", TimestampType()),
    ("tpep_dropoff_datetime", TimestampType()),
    ("passenger_count", DoubleType()),
    ("trip_distance", DoubleType()),
    ("ratecodeid", DoubleType()),
    ("store_and_fwd_flag", StringType()),
    ("pulocationid", IntegerType()),
    ("dolocationid", IntegerType()),
    ("payment_type", LongType()),
    *_MONEY,
    ("airport_fee", DoubleType()),
)

GREEN_BRONZE = _schema(
    ("vendorid", IntegerType()),
    ("lpep_pickup_datetime", TimestampType()),
    ("lpep_dropoff_datetime", TimestampType()),
    ("store_and_fwd_flag", StringType()),
    ("ratecodeid", DoubleType()),
    ("pulocationid", IntegerType()),
    ("dolocationid", IntegerType()),
    ("passenger_count", DoubleType()),
    ("trip_distance", DoubleType()),
    *_MONEY,
    ("ehail_fee", DoubleType()),
    ("payment_type", LongType()),
    ("trip_type", DoubleType()),
)

BRONZE_TRIP_SCHEMAS = {"yellow": YELLOW_BRONZE, "green": GREEN_BRONZE}

ZONES_SOURCE = _schema(
    ("LocationID", IntegerType()),
    ("Borough", StringType()),
    ("Zone", StringType()),
    ("service_zone", StringType()),
)
