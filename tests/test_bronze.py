import json

from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

from jobs.transforms.bronze import align_to_schema

TARGET = StructType(
    [
        StructField("vendorid", IntegerType()),
        StructField("passenger_count", DoubleType()),
        StructField("airport_fee", DoubleType()),
    ]
)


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
