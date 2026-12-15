"""tripflow command line.

    tripflow datasets                                   list and validate dataset specs
    tripflow download  -d nyc_tlc --from 2024-01 --to 2024-03
    tripflow ingest    -d nyc_tlc [--months ...]        landing -> bronze
    tripflow transform -d nyc_tlc [--months ...]        bronze  -> silver
    tripflow aggregate -d nyc_tlc [--months ...]        silver  -> gold
    tripflow run       -d nyc_tlc --from 2024-01 --to 2024-03   all of the above

Months are YYYY-MM. Without --months/--from/--to, stages process everything available.
Spark stages run through spark-submit (bin/tripflow-submit); `datasets` and `download`
need only Python.
"""

from __future__ import annotations

import argparse
import sys
import time

from tripflow import __version__
from tripflow.config import load_env
from tripflow.dataset import SpecError, list_datasets, load_dataset
from tripflow.periods import month_arg, month_range
from tripflow.spark import get_logger

log = get_logger("tripflow")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="tripflow", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--version", action="version", version=f"tripflow {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("-d", "--dataset", required=True, help="dataset spec in conf/datasets/<name>.yaml")
    common.add_argument("--env", help="conf/environments/<env>.yaml (default: $TRIPFLOW_ENV or local)")
    common.add_argument("--sources", nargs="+", help="limit to these sources (default: all in the spec)")
    when = common.add_argument_group("months")
    when.add_argument("--months", nargs="+", type=month_arg, help="explicit months, YYYY-MM")
    when.add_argument("--from", dest="start", type=month_arg, help="first month of a range")
    when.add_argument("--to", dest="end", type=month_arg, help="last month of a range (default: --from)")

    sub.add_parser("datasets", help="list and validate dataset specs")
    download = sub.add_parser("download", parents=[common], help="fetch raw files into the landing zone")
    download.add_argument("--force", action="store_true", help="download files again even if present")
    sub.add_parser("ingest", parents=[common], help="landing -> bronze")
    sub.add_parser("transform", parents=[common], help="bronze -> silver")
    sub.add_parser("aggregate", parents=[common], help="silver -> gold")
    run = sub.add_parser("run", parents=[common], help="download, ingest, transform and aggregate")
    run.add_argument("--no-download", action="store_true", help="use only files already landed")
    return parser


def _months(args) -> list[str] | None:
    if args.months and args.start:
        raise SystemExit("use either --months or --from/--to, not both")
    if args.start:
        return month_range(args.start, args.end or args.start)
    if args.end:
        raise SystemExit("--to needs --from")
    return args.months


def _sources(spec, requested: list[str] | None) -> list[str]:
    if not requested:
        return list(spec.sources)
    unknown = sorted(set(requested) - set(spec.sources))
    if unknown:
        raise SystemExit(f"unknown sources {unknown}; {spec.name} has {sorted(spec.sources)}")
    return requested


def cmd_datasets(_args) -> int:
    status = 0
    for name in list_datasets():
        try:
            spec = load_dataset(name)
        except SpecError as err:
            print(f"{name:<16} INVALID  {err}")
            status = 1
            continue
        print(f"{name:<16} {spec.title}  [sources: {', '.join(spec.sources)}]")
    return status


def cmd_download(args, spec, env, months) -> int:
    from tripflow.download import download_dataset

    if not months:
        raise SystemExit("download needs --months or --from/--to")
    force = getattr(args, "force", False)
    for result in download_dataset(spec, env.landing(spec.name), months, sources=args.sources, force=force):
        log.info("%s", result)
    return 0


def cmd_spark(args, spec, env, months) -> int:
    from tripflow.io import Lake
    from tripflow.pipeline import bronze, gold, silver
    from tripflow.spark import get_spark

    sources = _sources(spec, args.sources)
    if args.command == "run" and not args.no_download and months:
        cmd_download(args, spec, env, months)

    spark = get_spark(f"tripflow-{args.command}-{spec.name}")
    lake = Lake(spark, env, spec.name)
    landing = env.landing(spec.name)
    started = time.monotonic()

    if args.command in ("ingest", "run"):
        loaded = bronze.run(lake, spec, landing, months, sources)
        if args.command == "run":
            if not loaded:
                log.error("nothing was ingested; check the landing zone %s", landing)
                return 1
            months = loaded
    if args.command in ("transform", "run"):
        silver.build_zones(lake, spec)
        months = silver.build_trips(lake, spec, months, sources) or months
    if args.command in ("aggregate", "run"):
        gold.run(lake, months)

    log.info("%s finished for %s in %.0fs", args.command, spec.name, time.monotonic() - started)
    return 0


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.command == "datasets":
        return cmd_datasets(args)
    try:
        spec = load_dataset(args.dataset)
    except SpecError as err:
        raise SystemExit(str(err)) from None
    env = load_env(args.env)
    months = _months(args)
    if args.command == "download":
        return cmd_download(args, spec, env, months)
    return cmd_spark(args, spec, env, months)


if __name__ == "__main__":
    sys.exit(main())
