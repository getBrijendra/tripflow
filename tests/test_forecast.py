from __future__ import annotations

import math
from datetime import date, datetime, timedelta, timezone

import pytest
from pyspark.sql import functions as F

from tripflow.config import EnvConfig
from tripflow.dataset import ForecastSpec, SpecError, parse_dataset
from tripflow.ml import tracking
from tripflow.transforms import forecast as fc

T0 = datetime(2024, 1, 1, tzinfo=timezone.utc)
E0 = int(T0.timestamp())


def _zone_hourly(spark, rows):
    """rows: (location_id, date, hour, source, trips) -> gold.zone_hourly_demand shape."""
    return spark.createDataFrame(
        rows, "pu_location_id int, pickup_date date, pickup_hour int, source string, trips long"
    ).withColumn("pickup_month", F.date_format("pickup_date", "yyyy-MM"))


def _zones(spark):
    return spark.createDataFrame(
        [(1, "Manhattan", "Alpha"), (2, "Queens", "Beta"), (3, None, None)],
        "location_id int, borough string, zone string",
    )


def _synthetic(spark, days: int, zones=(1, 2)):
    """A daily rhythm per zone (busier zone 1), every hour present."""
    rows = []
    for d in range(days):
        day = date(2024, 1, 1) + timedelta(days=d)
        for h in range(24):
            for z in zones:
                noise = (d * 31 + h * 7 + z * 13) % 5  # deterministic, but not weekly-periodic
                trips = int(10 * z + 8 * math.sin(math.pi * h / 12) ** 2 + (5 if day.weekday() < 5 else 0) + noise)
                rows.append((z, day, h, "yellow", trips))
    return _zone_hourly(spark, rows)


def test_hourly_series_sums_sources_into_one_timestamp(spark):
    df = _zone_hourly(spark, [(1, date(2024, 1, 1), 5, "yellow", 3), (1, date(2024, 1, 1), 5, "green", 2)])
    row = fc.hourly_series(df).first()
    assert row.trips == 5.0
    assert int(row.ts.replace(tzinfo=timezone.utc).timestamp()) == E0 + 5 * 3600


def test_dense_grid_fills_gaps_with_zero_and_leaves_the_future_null(spark):
    series = fc.hourly_series(_zone_hourly(spark, [(1, date(2024, 1, 1), 0, "yellow", 4), (1, date(2024, 1, 1), 3, "yellow", 1)]))
    zones = spark.createDataFrame([(1, "Manhattan", "Alpha")], "pu_location_id int, pu_borough string, pu_zone string")
    grid = fc.dense_grid(series, zones, E0, E0 + 5 * 3600, observed_until=E0 + 3 * 3600).orderBy("ts")
    assert [r.trips for r in grid.collect()] == [4.0, 0.0, 0.0, 1.0, None, None]


def test_features_only_look_back_at_least_the_horizon(spark):
    horizon = 24
    hours = fc.history_hours(horizon) + 7 * 24  # a full week of rows, weekend included
    trips = spark.range(hours).select(
        F.lit(1).alias("pu_location_id"),
        F.lit("Manhattan").alias("pu_borough"),
        F.timestamp_seconds(F.lit(E0) + F.col("id") * 3600).alias("ts"),
        F.col("id").cast("double").alias("trips"),  # trips == hour index, so lags are easy to check
    )
    rows = fc.add_features(trips, horizon).orderBy("ts").collect()
    assert len(rows) == hours - fc.history_hours(horizon)
    for r in rows[:3]:
        assert r.lag_recent == r.trips - 24
        assert r.lag_day == r.trips - 24
        assert r.lag_week == r.trips - 168
        assert r.lag_2week == r.trips - 336
        # last 24 h average vs the same 24 h a week earlier, applied to last week's value
        level = (r.trips - 35.5 + 1) / (r.trips - 35.5 - 168 + 1)
        assert r.lag_week_scaled == pytest.approx((r.trips - 168) * level)
        weeks_before = int(r.trips // 168)  # earlier rows with the same weekday and hour
        assert r.weekhour_mean == pytest.approx(r.trips - 168 * (weeks_before + 1) / 2)
        assert r.mean_recent_24 == pytest.approx(r.trips - 24 - 11.5)  # mean of t-47 .. t-24
        assert r.same_hour_mean_7d == pytest.approx(r.trips - 24 * 4)  # mean of t-24 .. t-168 step 24
    assert {r.is_weekend for r in rows} == {0, 1}


def test_day_lag_rounds_short_horizons_up_to_a_whole_day():
    assert fc.day_lag(1) == 24
    assert fc.day_lag(24) == 24
    assert fc.day_lag(25) == 48
    assert fc.history_hours(24) == 2 * 168


def test_split_by_time_holds_out_the_last_days(spark):
    frame = spark.range(10 * 24).select(F.timestamp_seconds(F.lit(E0) + F.col("id") * 3600).alias("ts"))
    span = fc.Bounds(E0, E0 + (10 * 24 - 1) * 3600)
    train, valid, cutoff = fc.split_by_time(frame, span, validation_days=2)
    assert (train.count(), valid.count()) == (8 * 24, 2 * 24)
    assert cutoff == E0 + 8 * 24 * 3600


def test_regression_metrics(spark):
    df = spark.createDataFrame([(10.0, 12.0), (20.0, 18.0), (30.0, 30.0)], "trips double, prediction double")
    m = fc.regression_metrics(df)
    assert m["rmse"] == pytest.approx(math.sqrt(8 / 3))
    assert m["mae"] == pytest.approx(4 / 3)
    assert m["wape"] == pytest.approx(4 / 60)
    assert m["r2"] == pytest.approx(1 - (8 / 3) / (200 / 3))


def test_predictions_are_clipped_at_zero(spark):
    df = spark.createDataFrame([(-1.5,), (2.0,)], "prediction double")
    assert [r.prediction for r in fc.clip_predictions(df).collect()] == [0.0, 2.0]


def test_training_needs_enough_history(spark):
    with pytest.raises(RuntimeError, match="too little"):
        fc.training_frame(_synthetic(spark, days=10), _zones(spark), ForecastSpec(validation_days=7))


def test_scoring_frame_covers_exactly_the_next_horizon_hours(spark):
    spec = ForecastSpec(horizon_hours=24, min_daily_trips=1)
    rows, as_of = fc.scoring_frame(_synthetic(spark, days=16), _zones(spark), spec)
    assert as_of == E0 + (16 * 24 - 1) * 3600
    result = rows.collect()
    assert len(result) == 2 * 24
    assert all(r.trips is None and r.lag_recent is not None and r.lag_2week is not None for r in result)
    assert min(int(r.ts.replace(tzinfo=timezone.utc).timestamp()) for r in result) == as_of + 3600


@pytest.mark.parametrize(
    "policy, challenger, champion, expected",
    [
        ("auto", 5.0, None, True),
        ("auto", 5.0, 6.0, True),
        ("auto", 6.0, 5.0, False),
        ("always", 9.0, 5.0, True),
        ("never", 1.0, None, False),
    ],
)
def test_promotion_policy(policy, challenger, champion, expected):
    assert tracking.should_promote(policy, challenger, champion) is expected


def test_forecast_spec_is_validated(nyc):
    assert nyc.forecast.horizon_hours == 24
    assert nyc.forecast.max_depth == (5, 7)
    base = {
        "name": "x",
        "sources": {},
        "zones": {"file": "z.csv", "format": "csv", "columns": {"location_id": "id"}},
    }
    with pytest.raises(SpecError, match="horizon_hours"):
        parse_dataset({**base, "sources": {"a": _minimal_source()}, "forecast": {"horizon_hours": 0}})
    with pytest.raises(SpecError, match="forecast"):
        parse_dataset({**base, "sources": {"a": _minimal_source()}, "forecast": {"horizon": 24}})
    spec = parse_dataset({**base, "sources": {"a": _minimal_source()}, "forecast": {"max_depth": 4}})
    assert spec.forecast.max_depth == (4,)


def _minimal_source():
    return {
        "format": "parquet",
        "file": "a_{month}.parquet",
        "schema": {"p": "timestamp", "d": "timestamp", "pu": "int", "do": "int", "mi": "double", "t": "double"},
        "mapping": {"pickup_ts": "p", "dropoff_ts": "d", "pu_location_id": "pu", "do_location_id": "do",
                    "trip_distance_mi": "mi", "total_amount": "t"},
    }


def test_model_names_follow_the_storage_mode():
    local = EnvConfig(env="local", landing_path="/l", storage_mode="path", lakehouse_path="s3a://lake")
    uc = EnvConfig(env="databricks", landing_path="/l", storage_mode="catalog", catalog="tripflow",
                   mlflow_experiment_root="/Shared/tripflow")
    assert local.model_name("nyc_tlc", "demand_forecast") == "nyc_tlc_demand_forecast"
    assert uc.model_name("nyc_tlc", "demand_forecast") == "tripflow.nyc_tlc_ml.demand_forecast"
    assert uc.experiment("nyc_tlc", "demand_forecast") == "/Shared/tripflow/nyc_tlc-demand_forecast"


def test_train_register_promote_and_forecast(spark, tmp_path):
    """End to end on a file-based lake and MLflow store: two trainings, one forecast."""
    import mlflow
    from mlflow import MlflowClient

    from tripflow.dataset import DatasetSpec
    from tripflow.io import Lake
    from tripflow.ml import predict, train

    env = EnvConfig(
        env="test",
        landing_path=str(tmp_path / "landing"),
        storage_mode="path",
        lakehouse_path=str(tmp_path / "lake"),
        mlflow_tracking_uri=f"file:{tmp_path / 'mlruns'}",
        ml_tmp_path=str(tmp_path / "mlflow_tmp"),
    )
    spec = DatasetSpec(
        name="demo",
        title="demo",
        sources={},
        zones=None,
        quality=None,
        forecast=ForecastSpec(validation_days=3, min_daily_trips=1, max_iter=10, step_size=0.3, max_depth=(2, 3)),
    )
    lake = Lake(spark, env, "demo")
    # 35 days: two weeks feed the first features, then training still sees several weekends
    lake.write(_synthetic(spark, days=35), "gold", "zone_hourly_demand", partition_by=["pickup_month"])
    lake.write(_zones(spark), "silver", "zones")

    first = train.run(lake, spec, env, months=None)
    assert first.promoted and first.champion_rmse is None
    assert set(first.baselines) == set(fc.BASELINES)
    assert first.metrics["r2"] > 0.8  # a tiny model, but it has clearly learned the daily rhythm
    assert lake.read("ml", "demand_backtest").count() == 2 * 3 * 24

    second = train.run(lake, spec, env, months=None, promote="never")
    assert not second.promoted and second.champion_rmse == pytest.approx(first.metrics["rmse"])
    assert str(MlflowClient().get_model_version_by_alias(first.model_name, "champion").version) == first.version

    assert predict.run(lake, spec, env) == 2 * 24
    assert predict.run(lake, spec, env) == 2 * 24  # same as-of again: replaced, not duplicated
    out = lake.read("ml", "demand_forecast")
    assert out.count() == 2 * 24
    lo, hi, smallest = out.agg(F.min("hours_ahead"), F.max("hours_ahead"), F.min("predicted_trips")).first()
    assert (lo, hi) == (1, 24) and smallest >= 0
    assert set(r.model_version for r in out.select("model_version").distinct().collect()) == {first.version}

    runs = mlflow.search_runs(experiment_names=[env.experiment("demo", "demand_forecast")])
    assert len(runs) == 2 * (1 + 2)  # each training: a parent run and one child per max_depth
