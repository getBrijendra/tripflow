"""Bronze: load monthly TLC trip files from the landing zone into Delta.

Each file is read on its own, so months whose column types differ (TLC has changed
INT64/DOUBLE and column casing over the years) never conflict. Each month is written
with replaceWhere on _source_month: re-running a month replaces it instead of
duplicating it.

    spark-submit jobs/bronze/ingest_trips.py --service yellow [--months 2024-01 2024-02]
"""

from __future__ import annotations

import argparse
import os
import re

from jobs.common.cli import month_arg
from jobs.common.config import load_config
from jobs.common.io import write_table
from jobs.common.schemas import BRONZE_TRIP_SCHEMAS
from jobs.common.spark import get_logger, get_spark
from jobs.transforms.bronze import add_ingest_metadata, align_to_schema

log = get_logger("bronze.ingest_trips")

FILE_PATTERN = re.compile(r"^(?P<service>[a-z]+)_tripdata_(?P<month>\d{4}-\d{2})\.parquet$")


def discover_files(landing_dir: str, service: str, months: set[str] | None = None) -> list[tuple[str, str]]:
    """(month, path) for every landed file of a service, oldest first."""
    if not os.path.isdir(landing_dir):
        return []
    found = []
    for name in sorted(os.listdir(landing_dir)):
        match = FILE_PATTERN.match(name)
        if not match or match["service"] != service:
            continue
        if months and match["month"] not in months:
            continue
        found.append((match["month"], os.path.join(landing_dir, name)))
    return found


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--service", required=True, choices=sorted(BRONZE_TRIP_SCHEMAS))
    parser.add_argument("--months", nargs="*", type=month_arg, help="default: every landed file")
    parser.add_argument("--env", help="config in conf/<env>.yaml (default: $LAKE_ENV or local)")
    args = parser.parse_args(argv)

    cfg = load_config(args.env)
    landing_dir = cfg.landing("tlc", args.service)
    files = discover_files(landing_dir, args.service, set(args.months or []))
    if not files:
        log.warning("no %s files in %s; run the download step first", args.service, landing_dir)
        return

    spark = get_spark(f"bronze_{args.service}_trips")
    schema = BRONZE_TRIP_SCHEMAS[args.service]
    table = f"{args.service}_trips"

    for month, path in files:
        raw = spark.read.parquet(path)
        bronze = add_ingest_metadata(
            align_to_schema(raw, schema),
            service=args.service,
            source_file=os.path.basename(path),
            source_month=month,
        )
        write_table(
            bronze,
            cfg,
            "bronze",
            table,
            mode="overwrite",
            partition_by=["_source_month"],
            replace_where=f"_source_month = '{month}'",
        )
        log.info("bronze.%s <- %s", table, os.path.basename(path))

    log.info("loaded %d file(s) into bronze.%s", len(files), table)


if __name__ == "__main__":
    main()
