import json

from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

from tripflow.pipeline.bronze import discover
from tripflow.transforms.bronze import align_to_schema, to_struct

TARGET = to_struct({"vendorid": "int", "passenger_count": "double", "airport_fee": "double"})


def test_casts_renames_and_fills_missing_columns(spark):
    # Older TLC files: INT64 passenger_count, "VendorID" casing, no airport_fee.
    raw = spark.createDataFrame([(1, 2)], StructType([StructField("VendorID", LongType()), StructField("passenger_count", LongType())]))

    out = align_to_schema(raw, TARGET)

    assert out.schema["vendorid"].dataType == IntegerType()
    assert out.schema["passenger_count"].dataType == DoubleType()
    row = out.first()
    assert (row.vendorid, row.passenger_count, row.airport_fee) == (1, 2.0, None)
    assert row._rescued_data is None


def test_unknown_columns_are_rescued_not_dropped(spark):
    raw = spark.createDataFrame(
        [(1, 1.0, 1.75, "x")],
        StructType(
            [
                StructField("vendorid", IntegerType()),
                StructField("passenger_count", DoubleType()),
                StructField("Airport_fee", DoubleType()),
                StructField("new_fee", StringType()),
            ]
        ),
    )

    row = align_to_schema(raw, TARGET).first()

    assert row.airport_fee == 1.75  # matched despite the casing change
    assert json.loads(row._rescued_data) == {"new_fee": "x"}


def test_bad_values_become_null_instead_of_failing(spark):
    raw = spark.createDataFrame([("not-a-number",)], StructType([StructField("passenger_count", StringType())]))

    assert align_to_schema(raw, TARGET).first().passenger_count is None


def test_discover_finds_landed_months(tmp_path, nyc):
    folder = tmp_path / "yellow"
    folder.mkdir()
    for name in ("yellow_tripdata_2024-02.parquet", "yellow_tripdata_2024-01.parquet", "notes.txt", "yellow_tripdata_2024-03.parquet.part"):
        (folder / name).write_text("x")

    found = discover(str(tmp_path), nyc.sources["yellow"])
    assert [m for m, _ in found] == ["2024-01", "2024-02"]
    assert [m for m, _ in discover(str(tmp_path), nyc.sources["yellow"], ["2024-02"])] == ["2024-02"]
    assert discover(str(tmp_path), nyc.sources["green"]) == []
