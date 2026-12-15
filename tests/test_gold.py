from datetime import date

from tripflow.transforms.gold import daily_kpis, top_routes, zone_hourly_demand

COLUMNS = (
    "pickup_month string, pickup_date date, pickup_hour int, source string, pu_location_id int, pu_borough string, "
    "pu_zone string, do_location_id int, do_zone string, total_amount double, fare_amount double, tip_amount double, "
    "trip_duration_min double, trip_distance_mi double, passenger_count int"
)


def _trips(spark):
    d = date(2024, 1, 15)
    rows = [
        ("2024-01", d, 8, "yellow", 1, "Manhattan", "A", 2, "B", 20.0, 16.0, 4.0, 10.0, 2.0, 1),
        ("2024-01", d, 8, "yellow", 1, "Manhattan", "A", 2, "B", 30.0, 24.0, 0.0, 20.0, 4.0, 2),
        ("2024-01", d, 9, "yellow", 3, "Queens", "C", 2, "B", 50.0, 40.0, 10.0, 30.0, 10.0, 1),
    ]
    return spark.createDataFrame(rows, COLUMNS)


def test_zone_hourly_demand(spark):
    rows = {(r.pickup_hour, r.pu_location_id): r for r in zone_hourly_demand(_trips(spark)).collect()}

    assert rows[(8, 1)].trips == 2
    assert rows[(8, 1)].revenue == 50.0
    assert rows[(8, 1)].tip_rate == 0.1  # 4 / 40
    assert rows[(9, 3)].trips == 1


def test_daily_kpis(spark):
    row = daily_kpis(_trips(spark)).first()

    assert row.trips == 3
    assert row.revenue == 100.0
    assert row.avg_duration_min == 20.0


def test_top_routes_ranks_per_month(spark):
    routes = top_routes(_trips(spark), limit=1).collect()

    assert len(routes) == 1
    assert (routes[0].pu_zone, routes[0].do_zone, routes[0].trips, routes[0].rank) == ("A", "B", 2, 1)
