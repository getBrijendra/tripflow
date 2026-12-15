"""Silver: map any source onto the canonical trip model, then clean, de-duplicate and enrich."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from tripflow.canonical import SILVER_TRIP_COLUMNS, TRIP_FIELDS, TRIP_KEY_COLUMNS
from tripflow.dataset import QualitySpec, SourceSpec


def _mapped(value: str | dict | None) -> Column:
    if value is None:
        return F.lit(None)
    if isinstance(value, dict):
        return F.expr(value["expr"])
    return F.col(f"`{value}`")


def standardize_trips(df: DataFrame, source: SourceSpec) -> DataFrame:
    """Bronze rows of one source -> canonical trip columns plus derived time fields."""
    canonical = [
        _mapped(source.mapping.get(name)).cast(dtype).alias(name) for name, dtype in TRIP_FIELDS.items()
    ]
    trips = df.select(F.lit(source.name).alias("source"), *canonical, "_source_file", "_source_month")
    pickup, dropoff = F.col("pickup_ts"), F.col("dropoff_ts")
    return trips.withColumns(
        {
            "pickup_date": F.to_date(pickup),
            "pickup_month": F.date_format(pickup, "yyyy-MM"),
            "pickup_hour": F.hour(pickup),
            "trip_duration_min": (F.unix_timestamp(dropoff) - F.unix_timestamp(pickup)) / 60.0,
        }
    )


def add_trip_id(df: DataFrame) -> DataFrame:
    """Deterministic id: re-processing the same trip always yields the same key."""
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in TRIP_KEY_COLUMNS]
    return df.withColumn("trip_id", F.sha2(F.concat_ws("|", *parts), 256))


def quality_rules(q: QualitySpec) -> list[tuple[str, Column]]:
    """(reason, condition that marks a row as bad). A row may fail several rules."""
    col = F.col
    return [
        ("missing_timestamps", col("pickup_ts").isNull() | col("dropoff_ts").isNull()),
        ("non_positive_duration", col("trip_duration_min") <= 0),
        ("duration_too_long", col("trip_duration_min") > q.max_trip_minutes),
        # Monthly files often contain stray trips from other months and years.
        ("pickup_outside_source_month", col("pickup_month") != col("_source_month")),
        ("negative_amount", (col("fare_amount") < 0) | (col("total_amount") < 0)),
        (
            "invalid_distance",
            col("trip_distance_mi").isNull()
            | (col("trip_distance_mi") < 0)
            | (col("trip_distance_mi") > q.max_trip_miles),
        ),
        (
            "invalid_location",
            col("pu_location_id").isNull()
            | col("do_location_id").isNull()
            | ~col("pu_location_id").between(q.location_id_min, q.location_id_max)
            | ~col("do_location_id").between(q.location_id_min, q.location_id_max),
        ),
    ]


def apply_quality_rules(df: DataFrame, q: QualitySpec) -> DataFrame:
    """Add _dq_reasons: names of every rule the row fails (empty = valid)."""
    reasons = F.array(*[F.when(condition, F.lit(name)) for name, condition in quality_rules(q)])
    return df.withColumn("_dq_reasons", F.array_compact(reasons))


def split_by_quality(flagged: DataFrame) -> tuple[DataFrame, DataFrame]:
    valid = flagged.filter(F.size("_dq_reasons") == 0).drop("_dq_reasons")
    rejected = flagged.filter(F.size("_dq_reasons") > 0)
    return valid, rejected


def enrich_with_zones(trips: DataFrame, zones: DataFrame) -> DataFrame:
    """Add pickup/dropoff borough and zone. The zone table is small, so it is broadcast to
    every executor and the large trips table is never shuffled for this join."""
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
