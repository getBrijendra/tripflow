from datetime import datetime

from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from tripflow.canonical import SILVER_TRIP_COLUMNS
from tripflow.dataset import parse_dataset
from tripflow.transforms.trips import (
    add_trip_id,
    apply_quality_rules,
    enrich_with_zones,
    split_by_quality,
    standardize_trips,
    to_silver_trips,
)
from tripflow.transforms.zones import clean_zones


def _flag(df, nyc):
    return apply_quality_rules(add_trip_id(standardize_trips(df, nyc.sources["yellow"])), nyc.quality)


def test_standardize_maps_yellow_columns(yellow_bronze, nyc):
    row = standardize_trips(yellow_bronze(), nyc.sources["yellow"]).first()

    assert row.source == "yellow"
    assert row.pickup_ts == datetime(2024, 1, 15, 8, 0)
    assert row.pickup_month == "2024-01"
    assert row.pickup_hour == 8
    assert row.trip_duration_min == 20.0
    assert row.passenger_count == 1
    assert row.store_and_fwd is False
    assert row.ehail_fee is None  # not mapped for yellow


def test_mapping_expressions_convert_units(spark):
    from tests.test_dataset import MINIMAL

    source = parse_dataset(MINIMAL).sources["cabs"]
    df = spark.createDataFrame(
        [("2024-05-01 10:00:00", "2024-05-01 10:30:00", 1, 2, 10.0, 20.0, "f.csv", "2024-05")],
        "start string, `end` string, from_id int, to_id int, km double, total double, _source_file string, _source_month string",
    )

    row = standardize_trips(df, source).first()

    assert round(row.trip_distance_mi, 3) == 6.214
    assert row.trip_duration_min == 30.0
    assert row.vendor_id is None


def test_trip_id_is_deterministic_and_distinguishes_trips(yellow_bronze, nyc):
    df = add_trip_id(standardize_trips(yellow_bronze({}, {}, {"total_amount": 30.0}), nyc.sources["yellow"]))
    ids = [r.trip_id for r in df.collect()]

    assert ids[0] == ids[1]
    assert ids[0] != ids[2]


def test_valid_trip_passes_all_rules(yellow_bronze, nyc):
    assert _flag(yellow_bronze(), nyc).first()._dq_reasons == []


def test_quality_rules_report_every_failure(yellow_bronze, nyc):
    df = yellow_bronze(
        {"tpep_dropoff_datetime": datetime(2024, 1, 15, 7, 0)},  # before pickup
        {"tpep_pickup_datetime": datetime(2008, 12, 31, 23, 0), "tpep_dropoff_datetime": datetime(2009, 1, 1, 0, 0)},
        {"fare_amount": -5.0, "total_amount": -8.0, "trip_distance": 900.0},
        {"pulocationid": 0},
        {"tpep_dropoff_datetime": datetime(2024, 1, 17, 8, 0)},  # 48 hours
    )

    reasons = [r._dq_reasons for r in _flag(df, nyc).collect()]

    assert reasons[0] == ["non_positive_duration"]
    assert reasons[1] == ["pickup_outside_source_month"]
    assert reasons[2] == ["negative_amount", "invalid_distance"]
    assert reasons[3] == ["invalid_location"]
    assert reasons[4] == ["duration_too_long"]


def test_split_by_quality(yellow_bronze, nyc):
    valid, rejected = split_by_quality(_flag(yellow_bronze({}, {"pulocationid": 999}), nyc))

    assert valid.count() == 1
    assert "_dq_reasons" not in valid.columns
    assert rejected.count() == 1


def test_clean_zones_maps_and_cleans(spark, nyc):
    raw = spark.createDataFrame(
        [(" 1", "EWR", "Newark Airport", "EWR"), ("265", "N/A", "Outside of NYC", "N/A"), ("x", "a", "b", "c")],
        "LocationID string, Borough string, Zone string, service_zone string",
    )

    rows = {r.location_id: r for r in clean_zones(raw, nyc.zones.columns).collect()}

    assert set(rows) == {1, 265}
    assert rows[1].zone == "Newark Airport"
    assert rows[265].borough is None


def test_enrich_and_shape_silver_rows(spark, yellow_bronze, nyc):
    zones = spark.createDataFrame(
        [(161, "Manhattan", "Midtown Center"), (237, "Manhattan", "Upper East Side South")],
        StructType([StructField("location_id", IntegerType()), StructField("borough", StringType()), StructField("zone", StringType())]),
    )
    valid, _ = split_by_quality(_flag(yellow_bronze({}, {}), nyc))  # a duplicated trip

    silver = to_silver_trips(enrich_with_zones(valid, zones))

    assert silver.columns == SILVER_TRIP_COLUMNS
    assert silver.count() == 1
    row = silver.first()
    assert (row.pu_zone, row.do_zone) == ("Midtown Center", "Upper East Side South")
