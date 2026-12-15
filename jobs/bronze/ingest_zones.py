"""Bronze: load the TLC taxi zone lookup CSV into Delta (full refresh; 265 rows).

    spark-submit jobs/bronze/ingest_zones.py
"""

from __future__ import annotations

import argparse

from pyspark.sql import functions as F

from jobs.common.config import load_config
from jobs.common.io import write_table
from jobs.common.schemas import ZONES_SOURCE
from jobs.common.spark import get_logger, get_spark

log = get_logger("bronze.ingest_zones")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--env")
    args = parser.parse_args(argv)

    cfg = load_config(args.env)
    path = cfg.landing("tlc", "zones", "taxi_zone_lookup.csv")
    spark = get_spark("bronze_taxi_zones")

    zones = (
        spark.read.option("header", True)
        .schema(ZONES_SOURCE)
        .option("mode", "FAILFAST")
        .csv(path)
        .withColumns({"_source_file": F.lit("taxi_zone_lookup.csv"), "_ingested_at": F.current_timestamp()})
    )
    write_table(zones, cfg, "bronze", "taxi_zones", mode="overwrite")
    log.info("bronze.taxi_zones <- %s", path)


if __name__ == "__main__":
    main()
