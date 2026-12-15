"""tripflow command line.

    tripflow datasets                                   list and validate dataset specs
    tripflow download  -d nyc_tlc --from 2024-01 --to 2024-03
    tripflow ingest    -d nyc_tlc [--months ...]        landing -> bronze
    tripflow transform -d nyc_tlc [--months ...]        bronze  -> silver
    tripflow aggregate -d nyc_tlc [--months ...]        silver  -> gold
    tripflow run       -d nyc_tlc --from 2024-01 --to 2024-03   all of the above

    tripflow stream    -d nyc_tlc                       Kafka -> live Delta tables
    tripflow replay    -d nyc_tlc --day 2024-01-17 --start-hour 7 --hours 2 --speed 60

    tripflow train     -d nyc_tlc [--months ...]        gold -> demand model in MLflow
    tripflow forecast  -d nyc_tlc [--as-of ...]         next 24 hours per zone -> ml.demand_forecast

Months are YYYY-MM. Without --months/--from/--to, stages process everything available.
Spark stages run through spark-submit (bin/tripflow-submit); `datasets`, `download` and
`replay` need only Python.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import date, datetime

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

    base = argparse.ArgumentParser(add_help=False)
    base.add_argument("-d", "--dataset", required=True, help="dataset spec in conf/datasets/<name>.yaml")
    base.add_argument("--env", help="conf/environments/<env>.yaml (default: $TRIPFLOW_ENV or local)")
    base.add_argument("--sources", nargs="+", help="limit to these sources (default: all in the spec)")
    common = argparse.ArgumentParser(add_help=False, parents=[base])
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

    stream = sub.add_parser("stream", parents=[base], help="Kafka -> live Delta tables (runs until stopped)")
    stream.add_argument("--trigger", default="10 seconds", help="micro-batch interval (default: 10 seconds)")
    stream.add_argument("--available-now", action="store_true", help="process what is in Kafka now, then stop")
    stream.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"])
    stream.add_argument("--max-offsets-per-trigger", type=int, default=50_000)

    replay = sub.add_parser("replay", parents=[base], help="send a slice of landed history into Kafka")
    replay.add_argument("--day", required=True, type=date.fromisoformat, help="YYYY-MM-DD")
    replay.add_argument("--start-hour", type=int, default=7, choices=range(24), metavar="0-23")
    replay.add_argument("--hours", type=float, default=2.0, help="length of the slice (default: 2)")
    replay.add_argument("--speed", type=float, default=60.0, help="x real time; 0 = as fast as possible")

    train = sub.add_parser("train", parents=[common], help="train the zone demand forecaster (MLflow)")
    train.add_argument("--promote", default="auto", choices=["auto", "always", "never"],
                       help="move @champion: auto = only if better than the current champion")
    forecast = sub.add_parser("forecast", parents=[base], help="forecast zone demand with the champion model")
    forecast.add_argument("--as-of", type=datetime.fromisoformat, metavar="YYYY-MM-DDTHH:00",
                          help="forecast the hours after this one (default: the last hour in gold)")
    forecast.add_argument("--version", help="registered model version (default: @champion)")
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


def cmd_replay(args, spec, env) -> int:
    from tripflow.stream import replay as rp
    from tripflow.stream.kafka import Producer, ensure_topics, topic_for

    sources = _sources(spec, args.sources)
    start, end = rp.time_slice(args.day, args.start_hour, args.hours)
    month = start.strftime("%Y-%m")
    landing = env.landing(spec.name)

    streams = []
    for name in sources:
        source = spec.sources[name]
        path = rp.landed_file(landing, source, month)
        if not path:
            log.warning("no landed %s file for %s; run `tripflow download` first", name, month)
            continue
        table = rp.load_slice(path, source, start, end)
        log.info("%s: %d trips between %s and %s", name, table.num_rows, start, end)
        streams.append(rp.to_events(table, source, os.path.basename(path), month))
    if not streams:
        return 1

    topics = {name: topic_for(spec.name, name) for name in sources}
    ensure_topics(env, list(topics.values()))
    producer = Producer(env)

    def progress(stats):
        log.info("sent %d events, event time %s, %.0fs elapsed", stats.sent, stats.last_event, stats.elapsed_s)

    log.info("replaying at %sx real time (Ctrl+C to stop)", args.speed if args.speed > 0 else "max")
    try:
        stats = rp.replay(
            rp.merge_by_time(streams),
            lambda source, key, value: producer.send(topics[source], key, value),
            args.speed,
            on_progress=progress,
        )
    except KeyboardInterrupt:
        log.info("stopped")
        return 130
    finally:
        producer.flush()
    log.info("done: %d events (%s .. %s) in %.0fs, %d delivery errors",
             stats.sent, stats.first_event, stats.last_event, stats.elapsed_s, producer.errors)
    return 1 if producer.errors else 0


def cmd_stream(args, spec, env) -> int:
    from tripflow.spark import get_spark
    from tripflow.stream import job

    sources = _sources(spec, args.sources)
    # A stream holds its executors for as long as it runs: take one core and a small
    # executor by default, so batch jobs can still run on the same local worker.
    spark = get_spark(
        f"tripflow-stream-{spec.name}",
        {
            "spark.cores.max": os.environ.get("TRIPFLOW_STREAM_CORES", "1"),
            "spark.executor.memory": os.environ.get("TRIPFLOW_STREAM_EXECUTOR_MEMORY", "1g"),
            "spark.sql.streaming.stateStore.providerClass":
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        },
    )
    job.run(
        spark,
        env,
        spec,
        sources,
        trigger=args.trigger,
        available_now=args.available_now,
        starting_offsets=args.starting_offsets,
        max_offsets_per_trigger=args.max_offsets_per_trigger,
    )
    return 0


def cmd_ml(args, spec, env, months) -> int:
    from tripflow.io import Lake
    from tripflow.spark import get_spark

    spark = get_spark(f"tripflow-{args.command}-{spec.name}")
    lake = Lake(spark, env, spec.name)
    if args.command == "forecast":
        from tripflow.ml import predict

        return 0 if predict.run(lake, spec, env, as_of=args.as_of, version=args.version) else 1

    from tripflow.ml import train

    result = train.run(lake, spec, env, months, promote=args.promote)
    baseline, baseline_rmse = result.best_baseline
    log.info(
        "%s version %s: validation rmse %.3f (best naive forecast, %s: %.3f, %.1f%% lower), wape %.3f; %s",
        result.model_name, result.version, result.metrics["rmse"], baseline, baseline_rmse,
        100 * (1 - result.metrics["rmse"] / baseline_rmse) if baseline_rmse else float("nan"), result.metrics["wape"],
        "promoted to @champion" if result.promoted else "not promoted",
    )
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
    if args.command == "replay":
        return cmd_replay(args, spec, env)
    if args.command == "stream":
        return cmd_stream(args, spec, env)
    if args.command == "forecast":
        return cmd_ml(args, spec, env, None)
    months = _months(args)
    if args.command == "train":
        return cmd_ml(args, spec, env, months)
    if args.command == "download":
        return cmd_download(args, spec, env, months)
    return cmd_spark(args, spec, env, months)


if __name__ == "__main__":
    sys.exit(main())
