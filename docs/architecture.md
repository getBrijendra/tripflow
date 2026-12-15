# Architecture

## Data flow

```mermaid
flowchart TB
    subgraph Landing["Landing  (&lt;landing&gt;/&lt;dataset&gt;/...)"]
        F1[source A monthly files]
        F2[source B monthly files]
        Z[zone lookup]
    end

    subgraph Bronze
        B1[&lt;source&gt;_trips<br/>partitioned by _source_month]
        BZ[zones]
    end

    subgraph Silver
        SZ[zones]
        ST[trips<br/>partitioned by pickup_month]
        SQ[trips_quarantine]
    end

    subgraph Gold
        G1[zone_hourly_demand]
        G2[daily_kpis]
        G3[top_routes]
    end

    F1 & F2 -->|align_to_schema| B1
    Z --> BZ --> SZ
    B1 -->|map to canonical model,<br/>trip_id, quality rules| DQ{valid?}
    DQ -->|yes, broadcast join zones,<br/>MERGE on trip_id| ST
    DQ -->|no| SQ
    SZ -.-> ST
    ST --> G1 & G2 & G3
```

The dataset spec drives Bronze (which files, how to read them, which raw columns to keep) and
Silver (how raw columns map onto the canonical model, which quality limits apply). Gold only
sees the canonical model, so it is identical for every dataset.

## Local platform

```mermaid
flowchart LR
    Host[tripflow.ps1 / tripflow.sh] -->|docker compose exec| M
    subgraph Docker
        M[spark-master<br/>+ driver] --> W[spark-worker]
        M & W -->|s3a://lakehouse| S3[(SeaweedFS<br/>S3 API)]
        M & W -->|event logs| H[spark-history]
        M -->|runs, models| MF[MLflow<br/>tracking + registry]
    end
    Host -.->|bind mount: code, conf, data/landing| M & W
```

## Design decisions

**Bronze reads one file at a time.** Publishers change column types and casing between
periods (NYC TLC: `passenger_count` INT64 → DOUBLE, `airport_fee` / `Airport_fee`). One
`spark.read` over many files fails on those conflicts. Each file is cast to the spec's schema
with `try_cast`; unexpected columns are kept as JSON in `_rescued_data` (the same idea as
Databricks Auto Loader), so drift never drops data silently.

**Every write is re-runnable.** Bronze and Gold overwrite only the months being processed
(`replaceWhere`). Silver `MERGE`s on `trip_id`, a SHA-256 of the trip's identifying columns.
Running a stage twice produces the same tables.

**MERGE prunes partitions.** The MERGE condition includes `t.pickup_month IN (...)`, so Delta
only reads and rewrites files in the months being processed, not the whole table.

**Bad rows are quarantined, not dropped.** Each rule adds its name to `_dq_reasons`; a row can
fail several. Counts per reason are logged on every run.

| Rule | Typical cause |
|---|---|
| `missing_timestamps` | null pickup or dropoff |
| `non_positive_duration` | dropoff at or before pickup |
| `duration_too_long` | meter left running |
| `pickup_outside_source_month` | stray records from other periods (NYC TLC files contain 2002 and 2008 trips) |
| `negative_amount` | voids and refunds recorded as negative fares |
| `invalid_distance` | negative or implausibly long |
| `invalid_location` | location ids outside the zone table's range |

**No caching of the flagged set.** A monthly file arrives as one multi-million-row partition.
Caching blocks that size exhausted 2 GB executors, so the quarantine write re-scans Bronze
instead. It keeps only rejected rows, so the second pass is cheap, and memory stays bounded
however large a month is.

**Broadcast join for zones.** The zone table is tiny, so it is broadcast to every executor and
the trips table is never shuffled for enrichment.

**Timestamps.** Trip times are usually local wall-clock time without a zone. The session time
zone is UTC everywhere, so values are stored exactly as published.

**Portable I/O.** Stages only call `tripflow.io.Lake`, which resolves a table to a Delta path
locally or to a Unity Catalog name on Databricks. Cluster settings live in
`spark-defaults.conf` or the cluster configuration, never in code.

**SeaweedFS for local object storage.** It provides the S3 API that Spark's S3A connector
uses, the same code path as AWS S3. S3A change detection is switched off because
SeaweedFS ETags are not stable across ranged reads; Delta files are immutable, so the check
adds nothing.

## Live processing

Kafka → Structured Streaming reuses the dataset spec, the canonical mapping and the quality
rules, then keeps zone demand windows and surge alerts up to date with `foreachBatch` MERGEs.
See [streaming.md](streaming.md) for the design: event-time windows, watermarks,
`dropDuplicatesWithinWatermark`, the Gold-derived baseline, and why checkpoints live on a
shared volume, not in object storage.
