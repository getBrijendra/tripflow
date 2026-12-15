# Architecture and design decisions

## Medallion layers

```mermaid
flowchart TB
    subgraph Landing["Landing (raw files)"]
        Y[yellow_tripdata_YYYY-MM.parquet]
        GR[green_tripdata_YYYY-MM.parquet]
        Z[taxi_zone_lookup.csv]
    end

    subgraph Bronze
        BY[bronze.yellow_trips<br/>partitioned by _source_month]
        BG[bronze.green_trips<br/>partitioned by _source_month]
        BZ[bronze.taxi_zones]
    end

    subgraph Silver
        SZ[silver.zones]
        ST[silver.trips<br/>partitioned by pickup_month]
        SQ[silver.trips_quarantine]
    end

    Y -->|align_to_schema| BY
    GR -->|align_to_schema| BG
    Z --> BZ --> SZ
    BY & BG -->|standardize, trip_id,<br/>quality rules| DQ{valid?}
    DQ -->|yes + broadcast join zones| ST
    DQ -->|no| SQ
    SZ -.-> ST
```

## Local stack

```mermaid
flowchart LR
    Host[Windows host<br/>lake.ps1, download_tlc.py] -->|docker compose exec| M
    subgraph Docker
        M[spark-master<br/>+ driver] --> W[spark-worker]
        M & W -->|s3a://lakehouse| S3[(SeaweedFS<br/>S3 gateway)]
        M & W -->|event logs| H[spark-history]
    end
    Host -.->|bind mount: repo + data/landing| M & W
```

## Decisions

**Bronze reads one file at a time.** TLC has changed column types (`passenger_count` INT64 →
DOUBLE) and casing (`airport_fee` / `Airport_fee`) between months. Reading many months in one
`spark.read.parquet` call fails on these conflicts. Each file is cast to one bronze schema with
`try_cast`; columns nobody expected go into `_rescued_data` as JSON (the same idea as
Databricks Auto Loader's rescued data column), so schema drift never drops data silently.

**Every write can be re-run.** Bronze months are written with `replaceWhere`; silver trips are
`MERGE`d on a deterministic `trip_id` (SHA-256 of the trip's identifying columns). Running a job
twice gives the same tables.

**MERGE prunes partitions.** The MERGE condition includes `t.pickup_month IN (...)`, so Delta only
rewrites files in the months being processed, not the whole table.

**Bad rows are quarantined, not dropped.** Each rule adds its name to `_dq_reasons`; a row can fail
several. Reasons are logged as counts and kept in `silver.trips_quarantine` for inspection.

| Rule | Why it exists in this data |
|---|---|
| `missing_timestamps` | null pickup or dropoff |
| `non_positive_duration` | dropoff at or before pickup |
| `duration_over_24h` | meters left running |
| `pickup_outside_source_month` | files contain stray trips from other years (2002, 2008, 2009) |
| `negative_amount` | voids and refunds recorded as negative fares |
| `invalid_distance` | negative or > 500 miles |
| `invalid_location` | zone ids outside 1–265 |

**Broadcast join for zones.** 265 zone rows are broadcast to every executor, so the large trips
table is never shuffled for enrichment.

**Timestamps.** TLC times are NYC wall-clock with no zone. The session time zone is UTC
everywhere, so values are stored exactly as published.

**Portable jobs.** Jobs only call `jobs.common.io`, which resolves a table to a Delta path
(`s3a://lakehouse/silver/trips`) locally or a Unity Catalog name (`mobility.silver.trips`) on
Databricks. Cluster settings live in `spark-defaults.conf` / cluster config, not in code.
