"""Silver: one clean, de-duplicated, zone-enriched trips table across taxi services."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

MAX_TRIP_MINUTES = 24 * 60
MAX_TRIP_MILES = 500
MIN_LOCATION_ID, MAX_LOCATION_ID = 1, 265

_TIMESTAMP_PREFIX = {"yellow": "tpep", "green": "lpep"}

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

TRIP_KEY_COLUMNS = [
    "service_type",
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
    "service_type",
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


def standardize_trips(df: DataFrame, service: str) -> DataFrame:
    """Map a bronze table of one service onto the shared silver columns."""
    prefix = _TIMESTAMP_PREFIX[service]
    pickup = F.col(f"{prefix}_pickup_datetime")
    dropoff = F.col(f"{prefix}_dropoff_datetime")

    def optional(name: str, dtype: str = "double") -> Column:
        return (F.col(name) if name in df.columns else F.lit(None)).cast(dtype).alias(name)

    return df.select(
        F.lit(service).alias("service_type"),
        F.col("vendorid").cast("int").alias("vendor_id"),
        pickup.alias("pickup_ts"),
        dropoff.alias("dropoff_ts"),
        F.to_date(pickup).alias("pickup_date"),
        F.date_format(pickup, "yyyy-MM").alias("pickup_month"),
        F.hour(pickup).alias("pickup_hour"),
        ((F.unix_timestamp(dropoff) - F.unix_timestamp(pickup)) / 60.0).alias("trip_duration_min"),
        F.col("pulocationid").alias("pu_location_id"),
        F.col("dolocationid").alias("do_location_id"),
        F.col("passenger_count").cast("int").alias("passenger_count"),
        F.col("trip_distance").alias("trip_distance_mi"),
        F.col("ratecodeid").cast("int").alias("ratecode_id"),
        F.col("payment_type").cast("int").alias("payment_type"),
        optional("trip_type", "int"),
        (F.upper(F.col("store_and_fwd_flag")) == "Y").alias("store_and_fwd"),
        *[optional(c) for c in MONEY_COLUMNS],
        F.col("_source_file"),
        F.col("_source_month"),
    )


def add_trip_id(df: DataFrame) -> DataFrame:
    """Deterministic id, so re-processing the same trip always produces the same key."""
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in TRIP_KEY_COLUMNS]
    return df.withColumn("trip_id", F.sha2(F.concat_ws("|", *parts), 256))


def quality_rules() -> list[tuple[str, Column]]:
    """(reason, condition that marks a row as bad). A row may fail several rules."""
    col = F.col
    return [
        ("missing_timestamps", col("pickup_ts").isNull() | col("dropoff_ts").isNull()),
        ("non_positive_duration", col("trip_duration_min") <= 0),
        ("duration_over_24h", col("trip_duration_min") > MAX_TRIP_MINUTES),
        # TLC files contain stray trips from other months and years (even 2002/2008).
        ("pickup_outside_source_month", col("pickup_month") != col("_source_month")),
        ("negative_amount", (col("fare_amount") < 0) | (col("total_amount") < 0)),
        (
            "invalid_distance",
            col("trip_distance_mi").isNull()
            | (col("trip_distance_mi") < 0)
            | (col("trip_distance_mi") > MAX_TRIP_MILES),
        ),
        (
            "invalid_location",
            col("pu_location_id").isNull()
            | col("do_location_id").isNull()
            | ~col("pu_location_id").between(MIN_LOCATION_ID, MAX_LOCATION_ID)
            | ~col("do_location_id").between(MIN_LOCATION_ID, MAX_LOCATION_ID),
        ),
    ]


def apply_quality_rules(df: DataFrame) -> DataFrame:
    """Add _dq_reasons: the names of every rule the row fails (empty = valid)."""
    reasons = F.array(*[F.when(condition, F.lit(name)) for name, condition in quality_rules()])
    return df.withColumn("_dq_reasons", F.array_compact(reasons))


def split_by_quality(flagged: DataFrame) -> tuple[DataFrame, DataFrame]:
    valid = flagged.filter(F.size("_dq_reasons") == 0).drop("_dq_reasons")
    rejected = flagged.filter(F.size("_dq_reasons") > 0)
    return valid, rejected


def enrich_with_zones(trips: DataFrame, zones: DataFrame) -> DataFrame:
    """Add pickup/dropoff borough and zone. The zone table has 265 rows, so broadcast it
    to every executor and avoid shuffling the large trips table."""
    pickup = zones.select(
        F.col("location_id").alias("pu_location_id"),
        F.col("borough").alias("pu_borough"),
        F.col("zone").alias("pu_zone"),
    )
    dropoff = zones.select(
        F.col("location_id").alias("do_location_id"),
        F.col("borough").alias("do_borough"),
        F.col("zone").alias("do_zone"),
    )
    return trips.join(F.broadcast(pickup), "pu_location_id", "left").join(
        F.broadcast(dropoff), "do_location_id", "left"
    )


def to_silver_trips(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(["trip_id"]).select(*SILVER_TRIP_COLUMNS)
