"""Silver: the location dimension, mapped from the dataset's zone file."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from tripflow.canonical import ZONE_FIELDS


def _clean_text(column: Column) -> Column:
    value = F.trim(column)
    return F.when((value == "") | (F.upper(value) == "N/A"), F.lit(None)).otherwise(value)


def clean_zones(df: DataFrame, columns: dict[str, str]) -> DataFrame:
    """columns: canonical zone column -> raw column. Unmapped canonical columns are null."""
    selected = []
    for name, dtype in ZONE_FIELDS.items():
        raw = columns.get(name)
        if not raw:
            value = F.lit(None).cast(dtype)
        elif dtype == "string":
            value = _clean_text(F.col(f"`{raw}`").cast("string"))
        else:
            value = F.expr(f"try_cast(trim(`{raw}`) AS {dtype})")
        selected.append(value.alias(name))
    return df.select(*selected).filter(F.col("location_id").isNotNull()).dropDuplicates(["location_id"])
