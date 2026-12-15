"""Train the zone demand forecaster: gold history -> MLflow run -> registered model.

1. Build dense zone x hour features from gold.zone_hourly_demand.
2. Hold out the last `validation_days` and score two naive baselines on them.
3. Fit one GBT pipeline per max_depth (a nested MLflow run each); keep the best.
4. Log and register the best model, then score the current @champion on the same
   validation rows and move the alias only if the challenger wins (policy "auto").
5. Write the validation predictions to ml.demand_backtest for dashboards.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from tripflow import __version__
from tripflow.config import EnvConfig
from tripflow.dataset import DatasetSpec
from tripflow.io import Lake
from tripflow.ml import MODEL, tracking
from tripflow.spark import get_logger
from tripflow.transforms import forecast as fc

log = get_logger("tripflow.ml.train")


@dataclass
class TrainResult:
    run_id: str
    model_name: str
    version: str
    metrics: dict[str, float]
    baselines: dict[str, dict[str, float]]

    @property
    def best_baseline(self) -> tuple[str, float]:
        """The strongest naive forecast: the bar the model has to clear."""
        name = min(self.baselines, key=lambda b: self.baselines[b]["rmse"])
        return name, self.baselines[name]["rmse"]
    champion_rmse: float | None
    promoted: bool


def _iso(epoch: int) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")


def _prefixed(prefix: str, metrics: dict[str, float]) -> dict[str, float]:
    return {f"{prefix}_{k}": v for k, v in metrics.items() if k != "rows"}


def _score(model, rows: DataFrame) -> DataFrame:
    return fc.clip_predictions(model.transform(rows))


def _signature(model, rows: DataFrame):
    from mlflow.models import infer_signature

    sample = rows.select(*fc.MODEL_INPUTS).limit(20)
    return infer_signature(sample.toPandas(), model.transform(sample).select(fc.PREDICTION).toPandas())


def _champion_rmse(env: EnvConfig, name: str, valid: DataFrame) -> tuple[str | None, float | None]:
    """Score the current champion on this run's validation rows (same data, fair fight)."""
    current = tracking.champion_version(name)
    if current is None:
        return None, None
    try:
        model = tracking.load_spark_model(env, tracking.model_uri(name))
        return current.version, fc.regression_metrics(_score(model, valid))["rmse"]
    except Exception as err:  # an older model may not read today's features
        log.warning("could not score champion version %s (%s); treating it as not comparable", current.version, err)
        return current.version, None


def run(lake: Lake, spec: DatasetSpec, env: EnvConfig, months: list[str] | None, promote: str = "auto") -> TrainResult:
    import mlflow

    cfg = spec.forecast
    if not lake.exists("gold", "zone_hourly_demand"):
        raise RuntimeError("gold.zone_hourly_demand is missing: run the aggregate stage first")
    zone_hourly = lake.read("gold", "zone_hourly_demand")
    if months:
        zone_hourly = zone_hourly.filter(F.col("pickup_month").isin(months))

    frame, span = fc.training_frame(zone_hourly, lake.read("silver", "zones"), cfg)
    frame = frame.persist(StorageLevel.MEMORY_AND_DISK)
    train, valid, cutoff = fc.split_by_time(frame, span, cfg.validation_days)
    n_train, n_valid = train.count(), valid.count()
    zones = frame.select("pu_location_id").distinct().count()
    log.info("features: %d zones, %d training rows (%s .. %s), %d validation rows (%s .. %s)",
             zones, n_train, _iso(span.first), _iso(cutoff), n_valid, _iso(cutoff), _iso(span.last))

    name = env.model_name(spec.name, MODEL)
    experiment = tracking.configure(env, spec.name, MODEL)
    started = time.monotonic()

    with mlflow.start_run(run_name=f"gbt h{cfg.horizon_hours} {_iso(span.first)[:10]}..{_iso(span.last)[:10]}") as parent:
        mlflow.set_tags({"dataset": spec.name, "tripflow_version": __version__, "env": env.env})
        mlflow.log_params(
            {
                "horizon_hours": cfg.horizon_hours,
                "validation_days": cfg.validation_days,
                "min_daily_trips": cfg.min_daily_trips,
                "max_iter": cfg.max_iter,
                "step_size": cfg.step_size,
                "max_bins": cfg.max_bins,
                "max_depth_grid": ",".join(map(str, cfg.max_depth)),
                "features": ",".join(fc.MODEL_INPUTS),
                "train_from": _iso(span.first),
                "validate_from": _iso(cutoff),
                "validate_to": _iso(span.last),
                "zones": zones,
                "train_rows": n_train,
                "validation_rows": n_valid,
            }
        )

        baselines = {}
        for label, column in fc.BASELINES.items():
            baselines[label] = fc.regression_metrics(valid, prediction=column)
            mlflow.log_metrics(_prefixed(f"baseline_{label}", baselines[label]))
            log.info("baseline %-20s rmse %.3f  mae %.3f  wape %.3f",
                     label, baselines[label]["rmse"], baselines[label]["mae"], baselines[label]["wape"])

        best = None
        for depth in cfg.max_depth:
            with mlflow.start_run(run_name=f"max_depth={depth}", nested=True):
                mlflow.log_params({"max_depth": depth, "max_iter": cfg.max_iter, "step_size": cfg.step_size})
                fit_started = time.monotonic()
                model = fc.build_pipeline(depth, cfg.max_iter, cfg.step_size, cfg.max_bins).fit(train)
                metrics = fc.regression_metrics(_score(model, valid))
                mlflow.log_metrics({**_prefixed("val", metrics), "fit_seconds": time.monotonic() - fit_started})
                log.info("max_depth=%d  rmse %.3f  mae %.3f  wape %.3f  r2 %.3f  (%.0fs)",
                         depth, metrics["rmse"], metrics["mae"], metrics["wape"], metrics["r2"],
                         time.monotonic() - fit_started)
                if best is None or metrics["rmse"] < best[2]["rmse"]:
                    best = (depth, model, metrics)

        depth, model, metrics = best
        reference = min(b["rmse"] for b in baselines.values())
        mlflow.log_params({"best_max_depth": depth})
        mlflow.log_metrics({**_prefixed("val", metrics), "rmse_vs_best_baseline": metrics["rmse"] / reference if reference else float("nan")})
        mlflow.log_dict(fc.feature_importances(model), "feature_importances.json")

        import pyspark

        mlflow.spark.log_model(
            model,
            artifact_path="model",
            dfs_tmpdir=env.ml_tmp_path,
            signature=_signature(model, valid),
            pip_requirements=[f"pyspark=={pyspark.__version__}"],
        )
        version = str(mlflow.register_model(f"runs:/{parent.info.run_id}/model", name).version)
        tracking.tag_version(name, version, {"val_rmse": round(metrics["rmse"], 4), "max_depth": depth,
                                             "validate_from": _iso(cutoff), "validate_to": _iso(span.last)})

        champion, champion_rmse = _champion_rmse(env, name, valid)
        if champion_rmse is not None:
            mlflow.log_metric("champion_val_rmse", champion_rmse)
        promoted = tracking.should_promote(promote, metrics["rmse"], champion_rmse)
        if promoted:
            tracking.promote(name, version)
        else:
            log.info("kept @champion on version %s (rmse %.3f vs challenger %.3f)",
                     champion, champion_rmse or float("nan"), metrics["rmse"])
        mlflow.set_tags({"registered_version": version, "promoted": str(promoted).lower()})

        backtest = _score(model, valid).select(
            "ts",
            F.to_date("ts").alias("pickup_date"),
            "pu_location_id",
            "pu_borough",
            "pu_zone",
            F.col(fc.LABEL).alias("actual_trips"),
            F.round(fc.PREDICTION, 2).alias("predicted_trips"),
            F.col("lag_week").alias("last_week_trips"),
            F.lit(version).alias("model_version"),
            F.lit(parent.info.run_id).alias("run_id"),
        )
        lake.write(backtest, "ml", "demand_backtest", mode="overwrite")
        log.info("ml.demand_backtest written (%d rows); run %s in %s, %.0fs",
                 n_valid, parent.info.run_id, experiment, time.monotonic() - started)

    frame.unpersist()
    return TrainResult(parent.info.run_id, name, version, metrics, baselines, champion_rmse, promoted)
