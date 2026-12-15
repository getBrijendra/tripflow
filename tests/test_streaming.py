import json
from datetime import date, datetime

import pytest

from tripflow.config import EnvConfig
from tripflow.dataset import StreamingSpec
from tripflow.io import Lake
from tripflow.stream.job import WindowSink
from tripflow.transforms.streaming import demand_baseline, parse_events, surge_alerts, zone_demand_windows
from tripflow.transforms.trips import standardize_trips

SPEC = StreamingSpec(window_minutes=15, surge_ratio=2.0, surge_min_trips=3)


def test_parse_events_reads_json_payloads(spark, nyc):
    source = nyc.sources["yellow"]
    payload = {
        "tpep_pickup_datetime": "2024-01-17T07:30:00",
        "tpep_dropoff_datetime": "2024-01-17T07:45:00",
        "pulocationid": 237,
        "dolocationid": 161,
        "trip_distance": 1.5,
        "total_amount": 18.2,
        "unexpected": "ignored",
        "_source_file": "yellow_tripdata_2024-01.parquet",
        "_source_month": "2024-01",
    }
    raw = spark.createDataFrame([(json.dumps(payload).encode(), datetime(2024, 1, 17, 7, 30, 2))], "value binary, timestamp timestamp")

    row = standardize_trips(parse_events(raw, source), source).first()

    assert row.pickup_ts == datetime(2024, 1, 17, 7, 30)
    assert row.trip_duration_min == 15.0
    assert (row.pu_location_id, row.total_amount, row._source_month) == (237, 18.2, "2024-01")


TRIPS = "pickup_ts timestamp, source string, pu_location_id int, pu_borough string, pu_zone string, total_amount double, trip_duration_min double, trip_distance_mi double"


def _trips(spark, minutes, zone=237):
    rows = [(datetime(2024, 1, 17, 7, m), "yellow", zone, "Manhattan", "UES South", 10.0, 12.0, 2.0) for m in minutes]
    return spark.createDataFrame(rows, TRIPS)


def test_zone_demand_windows(spark):
    rows = zone_demand_windows(_trips(spark, [0, 5, 14, 15, 29]), 15).orderBy("window_start").collect()

    assert [(r.window_start.minute, r.trips, r.revenue) for r in rows] == [(0, 3, 30.0), (15, 2, 20.0)]
    assert rows[0].window_end == datetime(2024, 1, 17, 7, 15)


def _baseline(spark, trips_per_hour):
    # Two Wednesdays of history; 2024-01-17 is also a Wednesday.
    rows = [(d, 7, "yellow", 237, trips_per_hour) for d in (date(2024, 1, 3), date(2024, 1, 10))]
    gold = spark.createDataFrame(rows, "pickup_date date, pickup_hour int, source string, pu_location_id int, trips long")
    return demand_baseline(gold)


def test_demand_baseline_averages_over_days(spark):
    row = _baseline(spark, 8).first()
    assert (row.dow, row.hour, row.expected_trips_per_hour) == (4, 7, 8.0)


def test_surge_alerts_flag_only_unusual_windows(spark):
    windows = zone_demand_windows(_trips(spark, [0, 1, 2, 3, 4, 5]), 15)  # 6 trips in one window

    quiet = surge_alerts(windows, _baseline(spark, 20), SPEC)  # usual: 5 per 15 min
    busy = surge_alerts(windows, _baseline(spark, 8), SPEC).first()  # usual: 2 per 15 min

    assert quiet.count() == 0
    assert (busy.trips, busy.expected_trips, busy.surge_ratio) == (6, 2.0, 3.0)


def test_window_sink_upserts_and_is_replay_safe(spark, tmp_path):
    env = EnvConfig(env="test", landing_path=str(tmp_path), storage_mode="path", lakehouse_path=str(tmp_path / "lake"))
    lake = Lake(spark, env, "demo")
    sink = WindowSink(lake, _baseline(spark, 8), SPEC)

    sink(zone_demand_windows(_trips(spark, [0, 1, 2]), 15), 0)
    sink(zone_demand_windows(_trips(spark, [0, 1, 2, 3, 4, 5]), 15), 1)  # same window, updated count
    sink(zone_demand_windows(_trips(spark, [0, 1, 2, 3, 4, 5]), 15), 1)  # batch 1 retried

    demand = lake.read("stream", "zone_demand").collect()
    alerts = lake.read("stream", "surge_alerts").collect()
    assert [(r.window_start.minute, r.trips) for r in demand] == [(0, 6)]
    assert [(r.trips, r.surge_ratio) for r in alerts] == [(6, 3.0)]


def test_window_sink_ignores_empty_batches(spark, tmp_path):
    env = EnvConfig(env="test", landing_path=str(tmp_path), storage_mode="path", lakehouse_path=str(tmp_path / "lake"))
    lake = Lake(spark, env, "demo")

    WindowSink(lake, None, SPEC)(zone_demand_windows(_trips(spark, []), 15), 0)

    assert not lake.exists("stream", "zone_demand")


@pytest.mark.parametrize("missing", ["window_minutes", "surge_ratio"])
def test_streaming_spec_defaults(missing):
    assert getattr(StreamingSpec(), missing) > 0
