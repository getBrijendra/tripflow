"""The canonical trip model: the contract every dataset is mapped onto.

Silver and Gold only use these columns, so they work for any dataset whose spec maps to them.
"""

from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    DataType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    TimestampType,
)

TYPES: dict[str, DataType] = {
    "int": IntegerType(),
    "long": LongType(),
    "double": DoubleType(),
    "string": StringType(),
    "boolean": BooleanType(),
    "date": DateType(),
    "timestamp": TimestampType(),
}

MONEY_COLUMNS = [
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "congestion_surcharge",
    "airport_fee",
    "cbd_congestion_fee",
    "ehail_fee",
    "total_amount",
]

# Canonical columns a dataset spec can map, with their types. Unmapped columns are null.
TRIP_FIELDS: dict[str, str] = {
    "vendor_id": "int",
    "pickup_ts": "timestamp",
    "dropoff_ts": "timestamp",
    "pu_location_id": "int",
    "do_location_id": "int",
    "passenger_count": "int",
    "trip_distance_mi": "double",
    "ratecode_id": "int",
    "payment_type": "int",
    "trip_type": "int",
    "store_and_fwd": "boolean",
    **{c: "double" for c in MONEY_COLUMNS},
}

# Every dataset must provide these; the rest of the model is optional.
REQUIRED_TRIP_FIELDS = ("pickup_ts", "dropoff_ts", "pu_location_id", "do_location_id", "trip_distance_mi", "total_amount")

ZONE_FIELDS: dict[str, str] = {
    "location_id": "int",
    "borough": "string",
    "zone": "string",
    "service_zone": "string",
}

# Columns used to derive the deterministic trip_id.
TRIP_KEY_COLUMNS = [
    "source",
    "vendor_id",
    "pickup_ts",
    "dropoff_ts",
    "pu_location_id",
    "do_location_id",
    "trip_distance_mi",
    "total_amount",
]

SILVER_TRIP_COLUMNS = [
    "trip_id",
    "source",
    "vendor_id",
    "pickup_ts",
    "dropoff_ts",
    "pickup_date",
    "pickup_month",
    "pickup_hour",
    "trip_duration_min",
    "pu_location_id",
    "pu_borough",
    "pu_zone",
    "do_location_id",
    "do_borough",
    "do_zone",
    "passenger_count",
    "trip_distance_mi",
    "ratecode_id",
    "payment_type",
    "trip_type",
    "store_and_fwd",
    *MONEY_COLUMNS,
    "_source_file",
    "_source_month",
]
