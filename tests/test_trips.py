from datetime import datetime

from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from jobs.transforms.trips import (
    SILVER_TRIP_COLUMNS,
    add_trip_id,
    apply_quality_rules,
    enrich_with_zones,
    split_by_quality,
    standardize_trips,
    to_silver_trips,
)


def _flag(df):
    return apply_quality_rules(add_trip_id(standardize_trips(df, "yellow")))


def test_standardize_maps_yellow_columns(yellow_bronze):
    row = standardize_trips(yellow_bronze(), "yellow").first()

    assert row.service_type == "yellow"
    assert row.pickup_ts == datetime(2024, 1, 15, 8, 0)
    assert row.pickup_month == "2024-01"
    assert row.pickup_hour == 8
    assert row.trip_duration_min == 20.0
    assert row.passenger_count == 1
    assert row.store_and_fwd is False
    assert row.ehail_fee is None  # green-only column is present but null


def test_trip_id_is_deterministic_and_distinguishes_trips(yellow_bronze):
    df = add_trip_id(standardize_trips(yellow_bronze({}, {}, {"total_amount": 30.0}), "yellow"))
    ids = [r.trip_id for r in df.collect()]

    assert ids[0] == ids[1]
    assert ids[0] != ids[2]


def test_valid_trip_passes_all_rules(yellow_bronze):
    assert _flag(yellow_bronze()).first()._dq_reasons == []


def test_quality_rules_report_every_failure(yellow_bronze):
    df = yellow_bronze(
        {"tpep_dropoff_datetime": datetime(2024, 1, 15, 7, 0)},  # before pickup
        {"tpep_pickup_datetime": datetime(2008, 12, 31, 23, 0), "tpep_dropoff_datetime": datetime(2009, 1, 1, 0, 0)},
        {"fare_amount": -5.0, "total_amount": -8.0, "trip_distance": 900.0},
        {"pulocationid": 0},
        {"tpep_dropoff_datetime": datetime(2024, 1, 17, 8, 0)},  # 48 hours
    )

    reasons = [r._dq_reasons for r in _flag(df).collect()]

    assert reasons[0] == ["non_positive_duration"]
    assert reasons[1] == ["pickup_outside_source_month"]
    assert reasons[2] == ["negative_amount", "invalid_distance"]
    assert reasons[3] == ["invalid_location"]
    assert reasons[4] == ["duration_over_24h"]


def test_split_by_quality(yellow_bronze):
    valid, rejected = split_by_quality(_flag(yellow_bronze({}, {"pulocationid": 999})))

    assert valid.count() == 1
    assert "_dq_reasons" not in valid.columns
    assert rejected.count() == 1


def test_enrich_and_shape_silver_rows(spark, yellow_bronze):
    zones = spark.createDataFrame(
        [(161, "Manhattan", "Midtown Center"), (237, "Manhattan", "Upper East Side South")],
        StructType([StructField("location_id", IntegerType()), StructField("borough", StringType()), StructField("zone", StringType())]),
    )
    valid, _ = split_by_quality(_flag(yellow_bronze({}, {})))  # a duplicated trip

    silver = to_silver_trips(enrich_with_zones(valid, zones))

    assert silver.columns == SILVER_TRIP_COLUMNS
    assert silver.count() == 1
    row = silver.first()
    assert (row.pu_zone, row.do_zone) == ("Midtown Center", "Upper East Side South")
