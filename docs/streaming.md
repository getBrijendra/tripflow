# Live processing

TripFlow processes trips as they happen, with the same dataset spec, canonical model and
quality rules as the batch pipeline.

```mermaid
flowchart LR
    R[tripflow replay<br/>or a live producer] -->|JSON per trip| K[(Kafka<br/>tripflow.&lt;dataset&gt;.&lt;source&gt;)]
    K --> P[parse with the source schema<br/>map to canonical model<br/>trip_id + quality rules]
    P -->|append| E[stream.trip_events]
    P -->|valid only| D[watermark +<br/>dropDuplicatesWithinWatermark]
    D -->|broadcast zones| W[15-min windows<br/>per pickup zone]
    W -->|foreachBatch MERGE| Z[stream.zone_demand]
    W -->|vs gold baseline| S[stream.surge_alerts]
```

## Try it

Run the batch pipeline once first: surge detection compares live windows with the usual
demand learned from `gold.zone_hourly_demand`.

```powershell
.\tripflow.ps1 run -d nyc_tlc --from 2024-01 --to 2024-03   # history + baseline

# terminal 1: the stream (runs until Ctrl+C)
.\tripflow.ps1 stream -d nyc_tlc

# terminal 2: replay a Wednesday morning rush, two hours in one minute
.\tripflow.ps1 replay -d nyc_tlc --day 2024-01-17 --start-hour 7 --hours 2 --speed 120
```

The stream logs each micro-batch and every surge:

```text
nyc_tlc.trip_events   batch 3    rows 3508     357 rows/s  watermark -
SURGE yellow Clinton West    37 trips (usual 11.8, x3.1) at 2024-01-17 08:45:00
nyc_tlc.zone_demand   batch 2    rows 5221     147 rows/s  watermark 2024-01-17T07:39:11.000Z
```

On that replay: 10,413 events, 10,333 valid, 866 zone windows summing to exactly 10,333 trips,
8 surge alerts.

## Commands

| Command | Options |
|---|---|
| `stream -d <ds>` | `--trigger "10 seconds"`, `--available-now` (process what is in Kafka, then stop), `--starting-offsets earliest\|latest`, `--max-offsets-per-trigger N`, `--sources` |
| `replay -d <ds> --day YYYY-MM-DD` | `--start-hour 7`, `--hours 2`, `--speed 60` (x real time; 0 = as fast as possible), `--sources` |

`replay` reads the landed files for that month, so `download` or `run` must have fetched them.
It needs the spec's `pickup_ts` mapping to be a raw column, so it can sort and pace events.

## Tables

| Table | Written | Content |
|---|---|---|
| `stream.trip_events` | append, partitioned by `pickup_date` | every event in canonical form, with `_dq_reasons` and `is_valid` |
| `stream.zone_demand` | `MERGE` on window, source, zone | trips, revenue, duration and distance per pickup zone per window; updated as late events arrive |
| `stream.surge_alerts` | `MERGE` on window, source, zone | windows with `surge_ratio` × the usual demand and at least `surge_min_trips` |

## How it works

**One topic per source.** Sources have different raw schemas, so each topic is parsed with its
own schema and mapped onto the canonical model before the streams are unioned.

**Event time, not arrival time.** Windows use `pickup_ts`. The watermark (`watermark_minutes`,
default 30) bounds how long Spark waits for late events and how much state it keeps.

**Exactly-once results from at-least-once delivery.** Kafka can deliver a message twice.
`dropDuplicatesWithinWatermark(trip_id)` removes repeats before counting, and the
`foreachBatch` sink MERGEs on the window key, so a micro-batch that Spark retries after a
failure overwrites its own rows instead of adding them again.

**Surges are relative.** The baseline is the average trips for each source, zone, weekday and
hour across the gold history, divided by the number of those weekdays seen (zone-hours with no
trips have no gold row, so averaging rows alone would overstate quiet zones).

**Resource use.** A stream holds its executors while it runs. By default it takes one core and
a 1 GB executor (`TRIPFLOW_STREAM_CORES`, `TRIPFLOW_STREAM_EXECUTOR_MEMORY`), so batch jobs
can still run on the local worker. State lives in RocksDB, not on the JVM heap.

**Checkpoints.** Locally they live on a Docker volume shared by driver and executors.
Checkpoints need atomic renames, which object stores don't provide. On Databricks they go to a
Unity Catalog volume, and `--available-now` suits serverless jobs, which don't run
always-on triggers.

## Settings (dataset spec)

```yaml
streaming:
  window_minutes: 15
  watermark_minutes: 30
  surge_ratio: 2.0
  surge_min_trips: 20
```

Kafka connection settings belong to the environment (`conf/environments/<env>.yaml`):
`kafka.bootstrap_servers` and `kafka.options` (passed to Spark as `kafka.<key>`, e.g. SASL
settings for a managed cluster). `$TRIPFLOW_KAFKA_BOOTSTRAP` overrides the server list.
