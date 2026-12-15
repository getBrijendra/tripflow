"""Score the next `horizon` hours per zone with a registered model -> ml.demand_forecast.

Each forecast is kept with its as-of time, so later runs add new forecasts instead of
replacing old ones, and forecast accuracy can be checked against the actuals once they
land. Re-running for the same as-of time replaces that forecast (MERGE).
"""

from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import functions as F

from tripflow.config import EnvConfig
from tripflow.dataset import DatasetSpec
from tripflow.io import Lake
from tripflow.ml import MODEL, tracking
from tripflow.spark import get_logger
from tripflow.transforms import forecast as fc

log = get_logger("tripflow.ml.predict")

FORECAST_KEYS = ["as_of", "forecast_ts", "pu_location_id"]


def run(lake: Lake, spec: DatasetSpec, env: EnvConfig, as_of: datetime | None = None, version: str | None = None) -> int:
    from mlflow import MlflowClient

    if not lake.exists("gold", "zone_hourly_demand"):
        raise RuntimeError("gold.zone_hourly_demand is missing: run the pipeline first")
    tracking.configure(env, spec.name, MODEL)
    name = env.model_name(spec.name, MODEL)
    if version is None:
        current = tracking.champion_version(name)
        if current is None:
            raise RuntimeError(f"{name} has no @{tracking.CHAMPION} yet: run `tripflow train` first")
        version = current.version
    run_id = MlflowClient().get_model_version(name, version).run_id
    model = tracking.load_spark_model(env, tracking.model_uri(name, version))

    epoch = int(as_of.replace(tzinfo=timezone.utc).timestamp()) if as_of else None
    rows, as_of_epoch = fc.scoring_frame(
        lake.read("gold", "zone_hourly_demand"), lake.read("silver", "zones"), spec.forecast, epoch
    )
    forecast = fc.clip_predictions(model.transform(rows)).select(
        F.timestamp_seconds(F.lit(as_of_epoch)).alias("as_of"),
        F.col("ts").alias("forecast_ts"),
        ((F.unix_timestamp("ts") - F.lit(as_of_epoch)) / fc.HOUR).cast("int").alias("hours_ahead"),
        "pu_location_id",
        "pu_borough",
        "pu_zone",
        F.round(fc.PREDICTION, 2).alias("predicted_trips"),
        F.lit(name).alias("model_name"),
        F.lit(str(version)).alias("model_version"),
        F.lit(run_id).alias("run_id"),
        F.current_timestamp().alias("generated_at"),
    )
    metrics = lake.merge(forecast, "ml", "demand_forecast", keys=FORECAST_KEYS)
    written = int(metrics.get("numTargetRowsInserted", metrics.get("numOutputRows", 0))) + int(
        metrics.get("numTargetRowsUpdated", 0)
    )
    log.info("ml.demand_forecast: %s forecasts as of %s from %s version %s (%s)",
             written, datetime.fromtimestamp(as_of_epoch, tz=timezone.utc).strftime("%Y-%m-%d %H:%M"),
             name, version, metrics)
    return written
