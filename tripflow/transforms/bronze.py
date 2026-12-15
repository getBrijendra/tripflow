"""Bronze: land raw files as-is, with one stable schema per source."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DataType, StructField, StructType

from tripflow.canonical import TYPES


def to_struct(schema: dict[str, str]) -> StructType:
    return StructType([StructField(name, TYPES[dtype], True) for name, dtype in schema.items()])


def normalize_column_names(df: DataFrame) -> DataFrame:
    return df.toDF(*[c.strip().lower() for c in df.columns])


def _safe_cast(name: str, dtype: DataType) -> Column:
    # try_cast yields null instead of failing, so ANSI mode (the Databricks default) cannot
    # break ingestion on one odd value. Silver quality rules catch the nulls.
    return F.expr(f"try_cast(`{name}` AS {dtype.simpleString()})")


def align_to_schema(df: DataFrame, schema: StructType) -> DataFrame:
    """Cast a raw file to the target schema.

    - known columns are cast to the target type (names matched case-insensitively)
    - missing columns become typed nulls
    - unexpected columns are kept as JSON in _rescued_data, so schema drift never loses data
    """
    df = normalize_column_names(df)
    present = set(df.columns)
    expected = {f.name for f in schema.fields}

    columns = [
        (_safe_cast(f.name, f.dataType) if f.name in present else F.lit(None).cast(f.dataType)).alias(f.name)
        for f in schema.fields
    ]
    extra = sorted(present - expected)
    rescued = (
        F.to_json(F.struct(*[F.col(f"`{c}`").cast("string").alias(c) for c in extra]))
        if extra
        else F.lit(None).cast("string")
    )
    return df.select(*columns, rescued.alias("_rescued_data"))


def add_ingest_metadata(df: DataFrame, *, source: str, source_file: str, source_month: str) -> DataFrame:
    return df.withColumns(
        {
            "source": F.lit(source),
            "_source_file": F.lit(source_file),
            "_source_month": F.lit(source_month),
            "_ingested_at": F.current_timestamp(),
        }
    )
