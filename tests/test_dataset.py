import copy

import pytest

from tripflow.dataset import SpecError, list_datasets, load_dataset, parse_dataset
from tripflow.periods import month_range

MINIMAL = {
    "name": "demo_city",
    "zones": {"file": "zones.csv", "format": "csv", "columns": {"location_id": "id"}},
    "sources": {
        "cabs": {
            "format": "csv",
            "file": "cabs/{month}.csv",
            "schema": {"start": "string", "end": "string", "from_id": "int", "to_id": "int", "km": "double", "total": "double"},
            "mapping": {
                "pickup_ts": {"expr": "to_timestamp(start)"},
                "dropoff_ts": {"expr": "to_timestamp(`end`)"},
                "pu_location_id": "from_id",
                "do_location_id": "to_id",
                "trip_distance_mi": {"expr": "km * 0.621371"},
                "total_amount": "total",
            },
        }
    },
}


def test_bundled_specs_are_valid():
    assert "nyc_tlc" in list_datasets()
    for name in list_datasets():
        load_dataset(name)


def test_nyc_spec(nyc):
    assert set(nyc.sources) == {"yellow", "green"}
    green = nyc.sources["green"]
    assert green.mapping["pickup_ts"] == "lpep_pickup_datetime"
    assert green.mapping["airport_fee"] is None  # YAML merge override
    assert green.mapping["total_amount"] == "total_amount"  # inherited from the yellow mapping
    assert nyc.quality.location_id_max == 265


def test_file_template_and_regex(nyc):
    yellow = nyc.sources["yellow"]
    assert yellow.file_for("2024-02") == "yellow/yellow_tripdata_2024-02.parquet"
    assert yellow.url_for("2024-02").endswith("/trip-data/yellow_tripdata_2024-02.parquet")
    assert yellow.file_regex.match("yellow_tripdata_2024-02.parquet")["month"] == "2024-02"
    assert not yellow.file_regex.match("green_tripdata_2024-02.parquet")


def test_minimal_custom_dataset_parses():
    spec = parse_dataset(MINIMAL)
    assert spec.sources["cabs"].mapping["pu_location_id"] == "from_id"
    assert spec.quality.max_trip_minutes == 1440


@pytest.mark.parametrize(
    "mutate, message",
    [
        (lambda r: r["sources"]["cabs"]["mapping"].pop("total_amount"), "must provide"),
        (lambda r: r["sources"]["cabs"]["mapping"].update(color="from_id"), "non-canonical"),
        (lambda r: r["sources"]["cabs"]["mapping"].update(vendor_id="nope"), "not in the schema"),
        (lambda r: r["sources"]["cabs"]["schema"].update(km="float"), "unknown type"),
        (lambda r: r["sources"]["cabs"].update(file="cabs/data.csv"), "{month}"),
        (lambda r: r["zones"]["columns"].pop("location_id"), "location_id"),
        (lambda r: r.update(name="Demo City"), "lower_snake_case"),
    ],
)
def test_invalid_specs_are_rejected(mutate, message):
    raw = copy.deepcopy(MINIMAL)
    mutate(raw)
    with pytest.raises(SpecError, match=message):
        parse_dataset(raw)


def test_month_range():
    assert month_range("2023-11", "2024-02") == ["2023-11", "2023-12", "2024-01", "2024-02"]
    with pytest.raises(ValueError):
        month_range("2024-03", "2024-01")
