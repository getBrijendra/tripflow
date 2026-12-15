"""Structured Streaming job: Kafka trip events -> live Delta tables.

Two queries share one parsed, validated event stream:

    trip_events   every event with its quality verdict            (append)
    zone_demand   trips per pickup zone per event-time window     (update, foreachBatch MERGE)
      + surge_alerts  windows far above the zone's usual demand    (foreachBatch MERGE)

The mapping and quality rules are the batch pipeline's own, so live and batch results agree.
"""

from __future__ import annotations

from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery, StreamingQueryListener

from tripflow.config import EnvConfig
from tripflow.dataset import DatasetSpec, StreamingSpec
from tripflow.io import Lake
from tripflow.spark import get_logger
from tripflow.stream.kafka import ensure_topics, topic_for
from tripflow.transforms.streaming import WINDOW_KEYS, demand_baseline, parse_events, surge_alerts, zone_demand_windows
from tripflow.transforms.trips import (
    add_trip_id,
    apply_quality_rules,
    enrich_with_zones,
    split_by_quality,
    standardize_trips,
)

log = get_logger("tripflow.stream")


class WindowSink:
    """foreachBatch handler: upsert window counts, then upsert any surge alerts.

    MERGE keyed on (window_start, source, zone) keeps the sink idempotent: if Spark re-runs
    a micro-batch after a failure, the rows are overwritten, not duplicated.
    """

    def __init__(self, lake: Lake, baseline: DataFrame | None, spec: StreamingSpec):
        self.lake = lake
        self.baseline = baseline
        self.spec = spec

    def __call__(self, batch: DataFrame, batch_id: int) -> None:
        if batch.isEmpty():
            return
        batch = batch.persist()
        try:
            self.lake.merge(batch, "stream", "zone_demand", keys=WINDOW_KEYS)
            if self.baseline is not None:
                alerts = surge_alerts(batch, self.baseline, self.spec).persist()
                count = alerts.count()
                if count:
                    self.lake.merge(alerts, "stream", "surge_alerts", keys=WINDOW_KEYS)
                    for row in alerts.orderBy(F.desc("surge_ratio")).limit(3).collect():
                        log.info(
                            "SURGE %s %-28s %3d trips (usual %.1f, x%.1f) at %s",
                            row.source,
                            row.pu_zone,
                            row.trips,
                            row.expected_trips,
                            row.surge_ratio,
                            row.window_start,
                        )
                alerts.unpersist()
        finally:
            batch.unpersist()


class ProgressLogger(StreamingQueryListener):
    def onQueryStarted(self, event) -> None:
        log.info("query %s started", event.name)

    def onQueryProgress(self, event) -> None:
        p = event.progress
        if p.numInputRows:
            log.info(
                "%-26s batch %-4d rows %-7d %7.0f rows/s  watermark %s",
                p.name,
                p.batchId,
                p.numInputRows,
                p.processedRowsPerSecond or 0,
                (p.eventTime or {}).get("watermark", "-"),
            )

    def onQueryIdle(self, event) -> None:
        pass

    def onQueryTerminated(self, event) -> None:
        log.info("query %s terminated%s", event.id, f": {event.exception}" if event.exception else "")


def _ensure_zones(lake: Lake, spec: DatasetSpec, env: EnvConfig) -> DataFrame:
    if not lake.exists("silver", "zones"):
        from tripflow.pipeline import bronze, silver

        log.info("silver.zones missing: loading the zone file first")
        bronze.ingest_zones(lake, spec, env.landing(spec.name))
        silver.build_zones(lake, spec)
    return lake.read("silver", "zones")


def _baseline(lake: Lake) -> DataFrame | None:
    if not lake.exists("gold", "zone_hourly_demand"):
        log.warning("gold.zone_hourly_demand missing: surge alerts are off until a batch run builds it")
        return None
    baseline = demand_baseline(lake.read("gold", "zone_hourly_demand")).cache()
    log.info("surge baseline: %d zone/weekday/hour cells", baseline.count())
    return baseline


def build_queries(
    spark: SparkSession,
    env: EnvConfig,
    spec: DatasetSpec,
    sources: list[str],
    *,
    trigger: str = "10 seconds",
    available_now: bool = False,
    starting_offsets: str = "earliest",
    max_offsets_per_trigger: int = 50_000,
) -> list[StreamingQuery]:
    lake = Lake(spark, env, spec.name)
    zones = _ensure_zones(lake, spec, env)
    baseline = _baseline(lake)

    topics = {name: topic_for(spec.name, name) for name in sources}
    ensure_topics(env, list(topics.values()))
    kafka_options = {f"kafka.{k}": v for k, v in env.kafka_options.items()}

    frames = []
    for name, topic in topics.items():
        raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", env.kafka_bootstrap)
            .options(**kafka_options)
            .option("subscribe", topic)
            .option("startingOffsets", starting_offsets)
            .option("maxOffsetsPerTrigger", max_offsets_per_trigger)
            .option("failOnDataLoss", "false")
            .load()
        )
        source = spec.sources[name]
        frames.append(standardize_trips(parse_events(raw, source), source))
    flagged = apply_quality_rules(add_trip_id(reduce(DataFrame.unionByName, frames)), spec.quality)

    def triggered(writer):
        return writer.trigger(availableNow=True) if available_now else writer.trigger(processingTime=trigger)

    events = triggered(
        flagged.withColumn("is_valid", F.size("_dq_reasons") == 0)
        .writeStream.format("delta")
        .outputMode("append")
        .partitionBy("pickup_date")
        .option("checkpointLocation", env.checkpoint(spec.name, "trip_events"))
        .queryName(f"{spec.name}.trip_events")
    )

    s = spec.streaming
    valid, _ = split_by_quality(flagged)
    # Kafka delivers at least once: drop repeats of the same trip within the watermark,
    # so a retried send never inflates the counts.
    deduped = valid.withWatermark("pickup_ts", f"{s.watermark_minutes} minutes").dropDuplicatesWithinWatermark(
        ["trip_id"]
    )
    windows = zone_demand_windows(enrich_with_zones(deduped, zones), s.window_minutes)
    demand = triggered(
        windows.writeStream.outputMode("update")
        .foreachBatch(WindowSink(lake, baseline, s))
        .option("checkpointLocation", env.checkpoint(spec.name, "zone_demand"))
        .queryName(f"{spec.name}.zone_demand")
    )

    return [lake.start_stream(events, "stream", "trip_events"), demand.start()]


def run(spark: SparkSession, env: EnvConfig, spec: DatasetSpec, sources: list[str], **options) -> None:
    spark.streams.addListener(ProgressLogger())
    queries = build_queries(spark, env, spec, sources, **options)
    log.info("streaming %s from %s (Ctrl+C to stop)", spec.name, ", ".join(topic_for(spec.name, s) for s in sources))
    try:
        if options.get("available_now"):
            for query in queries:
                query.awaitTermination()
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        log.info("stopping")
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
    failed = [q for q in queries if q.exception()]
    if failed:
        raise RuntimeError(f"query {failed[0].name} failed: {failed[0].exception()}")
