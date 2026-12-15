"""Gold stage: analytics tables, rebuilt per pickup_month for the months processed."""

from __future__ import annotations

from pyspark.sql import functions as F

from tripflow.io import Lake, sql_in_list
from tripflow.spark import get_logger
from tripflow.transforms.gold import GOLD_TABLES

log = get_logger("tripflow.gold")


def run(lake: Lake, months: list[str] | None) -> list[str]:
    if not lake.exists("silver", "trips"):
        raise RuntimeError("silver.trips is missing: run the transform stage first")
    trips = lake.read("silver", "trips")
    if not months:
        months = sorted(r[0] for r in trips.select("pickup_month").distinct().collect())
    if not months:
        log.warning("silver.trips is empty")
        return []
    trips = trips.filter(F.col("pickup_month").isin(months))

    for name, build in GOLD_TABLES.items():
        lake.write(
            build(trips),
            "gold",
            name,
            mode="overwrite",
            partition_by=["pickup_month"],
            replace_where=f"pickup_month IN ({sql_in_list(months)})",
        )
        log.info("gold.%s written for %s", name, months)
    return months
