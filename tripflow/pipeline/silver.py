"""Silver stage: canonical, clean, de-duplicated and zone-enriched trips.

- rows failing a quality rule go to silver.trips_quarantine with the reasons
- valid rows are MERGEd into silver.trips on trip_id, so re-runs never duplicate trips
- the MERGE only touches the pickup_month partitions being processed
"""

from __future__ import annotations

from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from tripflow.dataset import DatasetSpec
from tripflow.io import Lake, sql_in_list
from tripflow.spark import get_logger
from tripflow.transforms.trips import (
    add_trip_id,
    apply_quality_rules,
    enrich_with_zones,
    split_by_quality,
    standardize_trips,
    to_silver_trips,
)
from tripflow.transforms.zones import clean_zones

log = get_logger("tripflow.silver")


def build_zones(lake: Lake, spec: DatasetSpec) -> None:
    if not lake.exists("bronze", "zones"):
        raise RuntimeError("bronze.zones is missing: run the ingest stage first")
    lake.write(clean_zones(lake.read("bronze", "zones"), spec.zones.columns), "silver", "zones", mode="overwrite")
    log.info("silver.zones written")


def build_trips(lake: Lake, spec: DatasetSpec, months: list[str] | None, sources: list[str]) -> list[str]:
    """Process the given months (default: every month in bronze). Returns the months processed."""
    frames: list[DataFrame] = []
    for name in sources:
        if not lake.exists("bronze", f"{name}_trips"):
            log.warning("bronze.%s_trips does not exist; skipping", name)
            continue
        bronze = lake.read("bronze", f"{name}_trips")
        if months:
            bronze = bronze.filter(F.col("_source_month").isin(months))
        frames.append(standardize_trips(bronze, spec.sources[name]))
    if not frames:
        log.warning("no bronze trips to process")
        return []

    standardized = reduce(DataFrame.unionByName, frames)
    months = months or sorted(r[0] for r in standardized.select("_source_month").distinct().collect())
    if not months:
        log.warning("bronze trip tables are empty")
        return []
    log.info("silver: processing %s from %s", months, sources)

    # Deliberately not cached: one monthly file is one multi-million-row partition, and
    # caching blocks that size exhausts executor memory. The quarantine write re-scans
    # bronze instead, but keeps only the rejected rows, so it is cheap.
    in_months = sql_in_list(months)
    valid, rejected = split_by_quality(apply_quality_rules(add_trip_id(standardized), spec.quality))

    silver = to_silver_trips(enrich_with_zones(valid, lake.read("silver", "zones")))
    metrics = lake.merge(
        silver,
        "silver",
        "trips",
        keys=["trip_id"],
        partition_by=["pickup_month"],
        target_filter=f"t.pickup_month IN ({in_months})",
    )
    log.info("silver.trips %s", _summarize(metrics))

    lake.write(
        rejected,
        "silver",
        "trips_quarantine",
        mode="overwrite",
        partition_by=["_source_month"],
        replace_where=f"_source_month IN ({in_months})",
    )
    quarantined = (
        lake.read("silver", "trips_quarantine")
        .filter(F.col("_source_month").isin(months))
        .select(F.explode("_dq_reasons").alias("reason"))
        .groupBy("reason")
        .count()
        .orderBy("reason")
        .collect()
    )
    for row in quarantined:
        log.info("quarantined %-28s %d", row["reason"], row["count"])
    return months


def _summarize(metrics: dict[str, str]) -> str:
    keys = ("numTargetRowsInserted", "numTargetRowsUpdated", "numOutputRows", "numFiles")
    return ", ".join(f"{k}={metrics[k]}" for k in keys if k in metrics) or str(metrics)
