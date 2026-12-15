"""Gold: analytics tables built from silver trips."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def _rate(numerator: str, denominator: str):
    total = F.sum(denominator)
    return F.when(total > 0, F.round(F.sum(numerator) / total, 4))


def zone_hourly_demand(trips: DataFrame) -> DataFrame:
    """Trips and revenue per pickup zone and hour: the base for demand forecasting."""
    return trips.groupBy(
        "pickup_month", "pickup_date", "pickup_hour", "source", "pu_location_id", "pu_borough", "pu_zone"
    ).agg(
        F.count("*").alias("trips"),
        F.round(F.sum("total_amount"), 2).alias("revenue"),
        F.round(F.avg("total_amount"), 2).alias("avg_total"),
        F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
        F.round(F.avg("trip_distance_mi"), 2).alias("avg_distance_mi"),
        _rate("tip_amount", "fare_amount").alias("tip_rate"),
    )


def daily_kpis(trips: DataFrame) -> DataFrame:
    """One row per day and source: volume, revenue and trip shape."""
    return trips.groupBy("pickup_month", "pickup_date", "source").agg(
        F.count("*").alias("trips"),
        F.round(F.sum("total_amount"), 2).alias("revenue"),
        F.round(F.avg("total_amount"), 2).alias("avg_total"),
        F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
        F.round(F.avg("trip_distance_mi"), 2).alias("avg_distance_mi"),
        F.round(F.avg("passenger_count"), 2).alias("avg_passengers"),
        _rate("tip_amount", "fare_amount").alias("tip_rate"),
        F.round(F.expr("percentile_approx(trip_duration_min, 0.5)"), 2).alias("median_duration_min"),
    )


def top_routes(trips: DataFrame, limit: int = 50) -> DataFrame:
    """The busiest pickup -> dropoff zone pairs per month and source, ranked."""
    routes = trips.groupBy(
        "pickup_month", "source", "pu_location_id", "pu_zone", "do_location_id", "do_zone"
    ).agg(
        F.count("*").alias("trips"),
        F.round(F.avg("total_amount"), 2).alias("avg_total"),
        F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
        F.round(F.avg("trip_distance_mi"), 2).alias("avg_distance_mi"),
    )
    rank = Window.partitionBy("pickup_month", "source").orderBy(F.desc("trips"), "pu_location_id", "do_location_id")
    return routes.withColumn("rank", F.row_number().over(rank)).filter(F.col("rank") <= limit)


GOLD_TABLES = {
    "zone_hourly_demand": zone_hourly_demand,
    "daily_kpis": daily_kpis,
    "top_routes": top_routes,
}
