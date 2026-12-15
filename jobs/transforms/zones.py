"""Silver: the taxi zone dimension (265 zones)."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _clean_text(name: str):
    value = F.trim(F.col(name))
    return F.when((value == "") | (value == "N/A"), F.lit(None)).otherwise(value)


def clean_zones(df: DataFrame) -> DataFrame:
    return (
        df.select(
            F.col("LocationID").cast("int").alias("location_id"),
            _clean_text("Borough").alias("borough"),
            _clean_text("Zone").alias("zone"),
            _clean_text("service_zone").alias("service_zone"),
        )
        .filter(F.col("location_id").isNotNull())
        .dropDuplicates(["location_id"])
    )
