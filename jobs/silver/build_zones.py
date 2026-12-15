"""Silver: clean taxi zone dimension (full refresh).

    spark-submit jobs/silver/build_zones.py
"""

from __future__ import annotations

import argparse

from jobs.common.config import load_config
from jobs.common.io import read_table, write_table
from jobs.common.spark import get_logger, get_spark
from jobs.transforms.zones import clean_zones

log = get_logger("silver.build_zones")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--env")
    args = parser.parse_args(argv)

    cfg = load_config(args.env)
    spark = get_spark("silver_zones")

    zones = clean_zones(read_table(spark, cfg, "bronze", "taxi_zones"))
    write_table(zones, cfg, "silver", "zones", mode="overwrite")
    log.info("silver.zones written")


if __name__ == "__main__":
    main()
