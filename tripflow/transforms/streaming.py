"""Live trip analytics: event parsing, windowed zone demand and surge detection.

Everything here is a plain DataFrame -> DataFrame function. The same code runs inside a
Structured Streaming query and on batch DataFrames in the tests.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from tripflow.dataset import SourceSpec, StreamingSpec
from tripflow.transforms.bronze import to_struct

EVENT_METADATA = ("_source_file", "_source_month")

WINDOW_KEYS = ["window_start", "source", "pu_location_id"]


def event_schema(source: SourceSpec) -> StructType:
    """JSON payload of a trip event: the source's raw columns plus provenance."""
    schema = to_struct(source.schema)
    return StructType([*schema.fields, *[StructField(c, StringType(), True) for c in EVENT_METADATA]])


def parse_events(raw: DataFrame, source: SourceSpec) -> DataFrame:
    """Kafka records (value = JSON) -> one row per event with the source's raw columns."""
    parsed = F.from_json(F.col("value").cast("string"), event_schema(source))
    return raw.select(parsed.alias("e"), F.col("timestamp").alias("_kafka_ts")).select("e.*", "_kafka_ts")


def zone_demand_windows(trips: DataFrame, window_minutes: int) -> DataFrame:
    """Trips and revenue per pickup zone in tumbling event-time windows."""
    window: Column = F.window("pickup_ts", f"{window_minutes} minutes")
    return (
        trips.groupBy(window.alias("w"), "source", "pu_location_id", "pu_borough", "pu_zone")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("revenue"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
            F.round(F.avg("trip_distance_mi"), 2).alias("avg_distance_mi"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "source",
            "pu_location_id",
            "pu_borough",
            "pu_zone",
            "trips",
            "revenue",
            "avg_duration_min",
            "avg_distance_mi",
        )
    )


def demand_baseline(zone_hourly: DataFrame) -> DataFrame:
    """Usual trips per hour for each source, zone, weekday and hour, from gold history.

    gold.zone_hourly_demand only has rows for hours with trips, so dividing by the
    number of rows would overstate quiet zones. Divide by how many of that weekday the
    history covers instead.
    """
    with_dow = zone_hourly.withColumn("dow", F.dayofweek("pickup_date"))
    days_per_dow = with_dow.groupBy("dow").agg(F.countDistinct("pickup_date").alias("days"))
    return (
        with_dow.groupBy("source", "pu_location_id", "dow", F.col("pickup_hour").alias("hour"))
        .agg(F.sum("trips").alias("total_trips"))
        .join(days_per_dow, "dow")
        .select(
            "source",
            "pu_location_id",
            "dow",
            "hour",
            (F.col("total_trips") / F.col("days")).alias("expected_trips_per_hour"),
        )
    )


def surge_alerts(windows: DataFrame, baseline: DataFrame, spec: StreamingSpec) -> DataFrame:
    """Windows with at least surge_ratio times the usual demand (and surge_min_trips)."""
    scale = spec.window_minutes / 60.0
    joined = windows.withColumns(
        {"dow": F.dayofweek("window_start"), "hour": F.hour("window_start")}
    ).join(F.broadcast(baseline), ["source", "pu_location_id", "dow", "hour"], "inner")
    expected = F.col("expected_trips_per_hour") * scale
    return (
        joined.withColumns({"expected_trips": F.round(expected, 1), "surge_ratio": F.round(F.col("trips") / expected, 2)})
        .filter((F.col("trips") >= spec.surge_min_trips) & (F.col("surge_ratio") >= spec.surge_ratio))
        .select(
            "window_start",
            "window_end",
            "source",
            "pu_location_id",
            "pu_borough",
            "pu_zone",
            "trips",
            "expected_trips",
            "surge_ratio",
            F.current_timestamp().alias("detected_at"),
        )
    )
