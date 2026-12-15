# NYC Mobility Lakehouse

A data platform built with Apache Spark and Delta Lake on the public
[NYC TLC trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page): batch
ingestion, data quality, streaming, ML demand forecasting and dashboards. It runs entirely on a
laptop with Docker, and the same job code deploys to Databricks.

## Architecture

```mermaid
flowchart LR
    TLC[NYC TLC<br/>monthly Parquet + zone CSV] -->|download_tlc.py| L[(Landing zone)]
    L --> B[Bronze<br/>raw, one schema per source]
    B --> S[Silver<br/>clean, de-duplicated,<br/>zone-enriched trips]
    B -.->|failed rules| Q[Silver quarantine]
    S --> G[Gold<br/>demand, revenue, routes]
    G --> D[Dashboard]
    S --> ML[Demand forecast<br/>MLlib + MLflow]
```

| | Local | Databricks |
|---|---|---|
| Compute | Spark 3.5 standalone cluster in Docker | Serverless / job clusters |
| Storage | Delta Lake on SeaweedFS (S3 API) | Delta Lake + Unity Catalog |
| Config | [`conf/local.yaml`](conf/local.yaml) | [`conf/databricks.yaml`](conf/databricks.yaml) |

More detail: [docs/architecture.md](docs/architecture.md).

## Quick start (Windows, PowerShell)

Needs Docker Desktop (give it at least 6 GB of memory) and Python 3.9+ for the download script.

```powershell
.\lake.ps1 up          # build the Spark image, start Spark + SeaweedFS
.\lake.ps1 download    # yellow + green taxi, 2024-01..2024-03 (~170 MB)
.\lake.ps1 pipeline    # bronze -> silver
.\lake.ps1 test        # unit tests, run inside the Spark container
```

More data: `.\lake.ps1 download --start 2023-01 --end 2024-12`, then `.\lake.ps1 pipeline` again.
Re-running is safe: every job is idempotent.

Run one job: `.\lake.ps1 job silver/build_trips --months 2024-02`

Query the tables: `.\lake.ps1 sql`, then
```sql
SELECT pu_borough, count(*) AS trips, round(avg(total_amount), 2) AS avg_total
FROM delta.`s3a://lakehouse/silver/trips`
GROUP BY pu_borough ORDER BY trips DESC;
```

| UI | URL |
|---|---|
| Spark master | http://localhost:8080 |
| Running job (driver) | http://localhost:4040 |
| Spark history | http://localhost:18080 |
| SeaweedFS filer | http://localhost:8888 |

Without PowerShell: `docker compose -f local/docker-compose.yml exec spark-master bash /opt/project/scripts/run_pipeline.sh`.

## Tables

| Table | Grain | Written by | How re-runs stay safe |
|---|---|---|---|
| `bronze.yellow_trips`, `bronze.green_trips` | one row per source row | `bronze/ingest_trips` | `replaceWhere` on `_source_month` |
| `bronze.taxi_zones` | one row per zone | `bronze/ingest_zones` | full overwrite |
| `silver.zones` | one row per zone | `silver/build_zones` | full overwrite |
| `silver.trips` | one row per unique trip | `silver/build_trips` | `MERGE` on `trip_id` |
| `silver.trips_quarantine` | rejected rows + `_dq_reasons` | `silver/build_trips` | `replaceWhere` on `_source_month` |

## Repository layout

```
conf/          environment configs (local, databricks)
jobs/
  common/      config, Spark session, Delta I/O, schemas
  transforms/  pure DataFrame -> DataFrame logic (unit tested)
  bronze/      ingestion entry points
  silver/      cleaning entry points
local/         Docker Compose stack and Spark image
scripts/       data download, spark-submit wrappers
tests/         pytest suite (local SparkSession + Delta)
docs/          architecture and design notes
```

## Roadmap

- [x] **1. Bronze**: schema-drift-safe ingestion of TLC Parquet and the zone lookup
- [x] **2. Silver**: data-quality rules with quarantine, de-duplication, broadcast zone join, MERGE
- [ ] **3. Gold**: hourly zone demand, revenue, routes, airports (window functions, OPTIMIZE/Z-ORDER)
- [ ] **4. Streaming**: Kafka trip replayer + Structured Streaming with watermarks
- [ ] **5. ML**: next-hour demand per zone with MLlib, tracked in MLflow
- [ ] **6. Orchestration**: Airflow DAGs, data-quality gates
- [ ] **7. Serving**: Postgres + dashboard
- [ ] **8. Performance write-up**: skew, AQE, partition sizing, with Spark UI evidence
- [ ] **9. Databricks**: Asset Bundle deploy, Auto Loader, Lakeflow pipeline, Unity Catalog
