"""Silver: clean, de-duplicate and enrich trips from every bronze service.

- rows that fail a data-quality rule go to silver.trips_quarantine with the reasons
- valid rows are MERGEd into silver.trips on trip_id, so re-runs never duplicate trips
- the MERGE only scans the pickup_month partitions being processed

    spark-submit jobs/silver/build_trips.py [--months 2024-01 2024-02] [--services yellow green]
"""

from __future__ import annotations

import argparse
from functools import reduce

from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from jobs.common.cli import month_arg, sql_in_list
from jobs.common.config import load_config
from jobs.common.io import merge_into, read_table, table_exists, write_table
from jobs.common.schemas import BRONZE_TRIP_SCHEMAS
from jobs.common.spark import get_logger, get_spark
from jobs.transforms.trips import (
    add_trip_id,
    apply_quality_rules,
    enrich_with_zones,
    split_by_quality,
    standardize_trips,
    to_silver_trips,
)

log = get_logger("silver.build_trips")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--months", nargs="*", type=month_arg, help="default: every month in bronze")
    parser.add_argument("--services", nargs="*", choices=sorted(BRONZE_TRIP_SCHEMAS), default=sorted(BRONZE_TRIP_SCHEMAS))
    parser.add_argument("--env")
    args = parser.parse_args(argv)

    cfg = load_config(args.env)
    spark = get_spark("silver_trips")

    if not table_exists(spark, cfg, "silver", "zones"):
        raise SystemExit("silver.zones is missing: run bronze/ingest_zones and silver/build_zones first")

    sources: list[DataFrame] = []
    for service in args.services:
        if not table_exists(spark, cfg, "bronze", f"{service}_trips"):
            log.warning("bronze.%s_trips does not exist yet; skipping", service)
            continue
        bronze = read_table(spark, cfg, "bronze", f"{service}_trips")
        if args.months:
            bronze = bronze.filter(F.col("_source_month").isin(args.months))
        sources.append(standardize_trips(bronze, service))

    if not sources:
        log.warning("nothing to process")
        return

    standardized = reduce(DataFrame.unionByName, sources)
    months = args.months or sorted(r[0] for r in standardized.select("_source_month").distinct().collect())
    if not months:
        log.warning("bronze tables are empty")
        return
    log.info("processing months %s for %s", months, args.services)

    # Both the valid and the rejected rows come from this DataFrame: cache it so the
    # bronze scan and quality checks run once, not once per output.
    flagged = apply_quality_rules(add_trip_id(standardized)).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        valid, rejected = split_by_quality(flagged)

        zones = read_table(spark, cfg, "silver", "zones")
        silver = to_silver_trips(enrich_with_zones(valid, zones))
        metrics = merge_into(
            silver,
            cfg,
            "silver",
            "trips",
            keys=["trip_id"],
            partition_by=["pickup_month"],
            target_filter=f"t.pickup_month IN ({sql_in_list(months)})",
        )
        log.info("silver.trips metrics: %s", metrics)

        write_table(
            rejected,
            cfg,
            "silver",
            "trips_quarantine",
            mode="overwrite",
            partition_by=["_source_month"],
            replace_where=f"_source_month IN ({sql_in_list(months)})",
        )
        reasons = (
            rejected.select(F.explode("_dq_reasons").alias("reason")).groupBy("reason").count().orderBy("reason").collect()
        )
        for row in reasons:
            log.info("quarantined %-28s %d", row["reason"], row["count"])
    finally:
        flagged.unpersist()


if __name__ == "__main__":
    main()
