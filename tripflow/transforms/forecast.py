"""Demand forecasting features: hourly pickups per zone, made dense and turned into lags.

The model is a direct forecast: the row for hour t carries only values observed at least
`horizon` hours before t, so one model predicts every hour of the next `horizon` hours
from data that exists when the forecast is made. Nothing here reads the future, which is
also what makes the time-based validation split honest.

All functions are DataFrame -> DataFrame (or a plain value) so they run the same way in
training, in scoring and in the tests.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from tripflow.dataset import ForecastSpec

HOUR = 3600
WEEK_HOURS = 168
LABEL = "trips"
PREDICTION = "prediction"

KEY_COLUMNS = ["pu_location_id", "ts"]
CATEGORICAL_FEATURES = ["pu_borough"]
NUMERIC_FEATURES = [
    "hour",
    "dow",
    "is_weekend",
    "lag_recent",  # the latest hour the forecast may see: t - horizon
    "lag_day",  # same hour on the latest complete day it may see
    "lag_week",  # same hour one week earlier
    "lag_2week",  # same hour two weeks earlier
    "lag_week_scaled",  # last week's value, scaled by how this week runs against last week
    "weekhour_mean",  # average of this weekday and hour over every earlier week it may see
    "mean_recent_24",  # average of the 24 hours ending at t - horizon
    "same_hour_mean_7d",  # average of the same hour on the 7 latest days it may see
]
MODEL_INPUTS = CATEGORICAL_FEATURES + NUMERIC_FEATURES


def day_lag(horizon: int) -> int:
    """The smallest whole number of days that is at least `horizon` hours."""
    return math.ceil(horizon / 24) * 24


def history_hours(horizon: int) -> int:
    """Hours of history a row needs before all its features exist."""
    return max(2 * WEEK_HOURS, day_lag(horizon) + 6 * 24, horizon + 23 + WEEK_HOURS)


def hourly_series(zone_hourly: DataFrame) -> DataFrame:
    """gold.zone_hourly_demand -> trips per pickup zone and hour, all sources together."""
    start_of_hour = F.unix_timestamp(F.col("pickup_date").cast("timestamp")) + F.col("pickup_hour") * HOUR
    return (
        zone_hourly.groupBy("pu_location_id", "pickup_date", "pickup_hour")
        .agg(F.sum("trips").alias(LABEL))
        .select("pu_location_id", F.timestamp_seconds(start_of_hour).alias("ts"), F.col(LABEL).cast("double"))
    )


@dataclass(frozen=True)
class Bounds:
    """First and last observed hour, as epoch seconds (no time zone surprises on collect)."""

    first: int
    last: int

    @property
    def hours(self) -> int:
        return (self.last - self.first) // HOUR + 1


def bounds(series: DataFrame) -> Bounds | None:
    row = series.agg(F.min(F.unix_timestamp("ts")), F.max(F.unix_timestamp("ts"))).first()
    return Bounds(int(row[0]), int(row[1])) if row[0] is not None else None


def active_zones(series: DataFrame, zones: DataFrame, span: Bounds, min_daily_trips: float) -> DataFrame:
    """Zones worth forecasting: at least min_daily_trips a day on average over the span."""
    days = span.hours / 24
    busy = (
        series.groupBy("pu_location_id")
        .agg(F.sum(LABEL).alias("total"))
        .filter(F.col("total") / F.lit(days) >= min_daily_trips)
    )
    names = zones.select(
        F.col("location_id").alias("pu_location_id"),
        F.coalesce("borough", F.lit("Unknown")).alias("pu_borough"),
        F.coalesce("zone", F.lit("Unknown")).alias("pu_zone"),
    )
    return busy.join(names, "pu_location_id", "left").select(
        "pu_location_id",
        F.coalesce("pu_borough", F.lit("Unknown")).alias("pu_borough"),
        F.coalesce("pu_zone", F.lit("Unknown")).alias("pu_zone"),
    )


def dense_grid(series: DataFrame, zones: DataFrame, first: int, last: int, observed_until: int) -> DataFrame:
    """One row per zone and hour from first to last (epoch seconds, inclusive).

    Hours up to observed_until with no trips get 0, because no pickups is a real
    observation. Hours after it stay null: those are the hours being forecast.
    """
    spark = series.sparkSession
    hours = spark.range(0, (last - first) // HOUR + 1).select(
        F.timestamp_seconds(F.lit(first) + F.col("id") * HOUR).alias("ts")
    )
    observed = F.unix_timestamp("ts") <= observed_until
    return (
        zones.crossJoin(hours)
        .join(series, KEY_COLUMNS, "left")
        .withColumn(LABEL, F.when(observed, F.coalesce(F.col(LABEL), F.lit(0.0))))
    )


def add_features(grid: DataFrame, horizon: int) -> DataFrame:
    """Calendar and lag features for a dense grid. Rows without a full history are dropped."""
    w = Window.partitionBy("pu_location_id").orderBy("ts")
    day0 = day_lag(horizon)
    same_hour = [F.lag(LABEL, day0 + 24 * k).over(w) for k in range(7)]
    dow = F.dayofweek("ts")
    recent = w.rowsBetween(-(horizon + 23), -horizon)
    week_before = w.rowsBetween(-(horizon + 23 + WEEK_HOURS), -(horizon + WEEK_HOURS))
    # +1 keeps the ratio finite for zones with a quiet day
    level = (F.avg(LABEL).over(recent) + 1) / (F.avg(LABEL).over(week_before) + 1)
    # On a dense grid each (zone, weekday, hour) has one row a week, so "rows before the
    # previous one" is "every week up to t - 1 week": an expanding seasonal profile.
    weekhour = Window.partitionBy("pu_location_id", F.dayofweek("ts"), F.hour("ts")).orderBy("ts")
    return (
        grid.withColumns(
            {
                "hour": F.hour("ts"),
                "dow": dow,
                "is_weekend": dow.isin(1, 7).cast("int"),
                "lag_recent": F.lag(LABEL, horizon).over(w),
                "lag_day": F.lag(LABEL, day0).over(w),
                "lag_week": F.lag(LABEL, WEEK_HOURS).over(w),
                "lag_2week": F.lag(LABEL, 2 * WEEK_HOURS).over(w),
                "lag_week_scaled": F.lag(LABEL, WEEK_HOURS).over(w) * level,
                "weekhour_mean": F.avg(LABEL).over(weekhour.rowsBetween(Window.unboundedPreceding, -1)),
                "mean_recent_24": F.avg(LABEL).over(recent),
                "same_hour_mean_7d": sum(same_hour[1:], same_hour[0]) / F.lit(7.0),
                "_row": F.row_number().over(w),
            }
        )
        .filter(F.col("_row") > history_hours(horizon))
        .drop("_row")
    )


def training_frame(zone_hourly: DataFrame, zones: DataFrame, spec: ForecastSpec) -> tuple[DataFrame, Bounds]:
    """Feature rows with a known label, for every busy zone and every hour of the history."""
    series = hourly_series(zone_hourly)
    span = bounds(series)
    if span is None:
        raise RuntimeError("gold.zone_hourly_demand has no rows for these months")
    needed = history_hours(spec.horizon_hours) + spec.validation_days * 24 * 2
    if span.hours < needed:
        raise RuntimeError(
            f"{span.hours} hours of history is too little: features need {history_hours(spec.horizon_hours)} "
            f"and validation needs {spec.validation_days} days, so train on at least {math.ceil(needed / 24)} days"
        )
    busy = active_zones(series, zones, span, spec.min_daily_trips)
    grid = dense_grid(series, busy, span.first, span.last, observed_until=span.last)
    return add_features(grid, spec.horizon_hours), span


def scoring_frame(
    zone_hourly: DataFrame, zones: DataFrame, spec: ForecastSpec, as_of: int | None = None
) -> tuple[DataFrame, int]:
    """Feature rows for the `horizon` hours after as_of (default: the last observed hour)."""
    series = hourly_series(zone_hourly)
    span = bounds(series)
    if span is None:
        raise RuntimeError("gold.zone_hourly_demand is empty")
    as_of = span.last if as_of is None else as_of
    series = series.filter(F.unix_timestamp("ts") <= as_of)
    history = history_hours(spec.horizon_hours)
    first = as_of - history * HOUR
    if first < span.first:
        raise RuntimeError(f"forecasting needs {history} hours of history before the as-of time")
    busy = active_zones(series, zones, Bounds(span.first, as_of), spec.min_daily_trips)
    grid = dense_grid(series, busy, first, as_of + spec.horizon_hours * HOUR, observed_until=as_of)
    rows = add_features(grid, spec.horizon_hours).filter(F.unix_timestamp("ts") > as_of)
    return rows, as_of


def split_by_time(frame: DataFrame, span: Bounds, validation_days: int) -> tuple[DataFrame, DataFrame, int]:
    """Train on everything before the last validation_days, validate on those days."""
    cutoff = span.last + HOUR - validation_days * 24 * HOUR
    at = F.unix_timestamp("ts")
    return frame.filter(at < cutoff), frame.filter(at >= cutoff), cutoff


def clip_predictions(df: DataFrame, column: str = PREDICTION) -> DataFrame:
    """Trip counts are never negative; boosted trees can dip below zero in quiet hours."""
    return df.withColumn(column, F.greatest(F.col(column), F.lit(0.0)))


def regression_metrics(df: DataFrame, prediction: str = PREDICTION, label: str = LABEL) -> dict[str, float]:
    """RMSE, MAE, WAPE (sum |error| / sum actual) and R^2 in one pass."""
    err = F.col(prediction) - F.col(label)
    row = df.agg(
        F.avg(err * err).alias("mse"),
        F.avg(F.abs(err)).alias("mae"),
        F.sum(F.abs(err)).alias("abs_err"),
        F.sum(label).alias("actual"),
        F.var_pop(label).alias("var"),
        F.count("*").alias("rows"),
    ).first()
    if not row["rows"]:
        raise ValueError("no rows to score")
    return {
        "rmse": math.sqrt(row["mse"]),
        "mae": row["mae"],
        "wape": row["abs_err"] / row["actual"] if row["actual"] else float("nan"),
        "r2": 1 - row["mse"] / row["var"] if row["var"] else float("nan"),
        "rows": float(row["rows"]),
    }


BASELINES = {
    "same_hour_last_week": "lag_week",
    "same_hour_7d_mean": "same_hour_mean_7d",
    "same_weekhour_mean": "weekhour_mean",
}


def build_pipeline(max_depth: int, max_iter: int, step_size: float, max_bins: int = 32, seed: int = 42):
    """Borough index + feature vector + gradient-boosted trees, as one Spark ML Pipeline."""
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import StringIndexer, VectorAssembler
    from pyspark.ml.regression import GBTRegressor

    indexer = StringIndexer(inputCol="pu_borough", outputCol="borough_idx", handleInvalid="keep")
    assembler = VectorAssembler(inputCols=NUMERIC_FEATURES + ["borough_idx"], outputCol="features")
    gbt = GBTRegressor(
        labelCol=LABEL,
        featuresCol="features",
        predictionCol=PREDICTION,
        maxDepth=max_depth,
        maxIter=max_iter,
        stepSize=step_size,
        maxBins=max_bins,
        subsamplingRate=0.8,
        seed=seed,
    )
    return Pipeline(stages=[indexer, assembler, gbt])


def feature_importances(model) -> dict[str, float]:
    """GBT feature importances by feature name, largest first."""
    names = NUMERIC_FEATURES + ["borough_idx"]
    scores = model.stages[-1].featureImportances.toArray()
    return dict(sorted(((n, round(float(s), 4)) for n, s in zip(names, scores)), key=lambda kv: -kv[1]))
