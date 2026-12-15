# TripFlow

**A Spark + Delta Lake platform for trip-level mobility data.** Point it at any city's or
provider's trip records, describe them in one YAML file, and TripFlow ingests, validates,
de-duplicates, enriches and aggregates them into analytics-ready Delta tables, in batch and
live from Kafka, and forecasts tomorrow's demand per zone with Spark MLlib and MLflow. It runs
on a laptop with Docker and deploys unchanged to Databricks.

![Spark 3.5](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C)
![Delta Lake 3.2](https://img.shields.io/badge/Delta%20Lake-3.2-00ADD4)
![Kafka 3.9](https://img.shields.io/badge/Apache%20Kafka-3.9-231F20)
![MLflow 2.19](https://img.shields.io/badge/MLflow-2.19-0194E2)
![License: MIT](https://img.shields.io/badge/license-MIT-blue)

```text
.\tripflow.ps1 run -d nyc_tlc --from 2024-01 --to 2024-03

tripflow.bronze | bronze.yellow_trips <- yellow_tripdata_2024-01.parquet
...
tripflow.silver | silver.trips numOutputRows=9581586, numFiles=48
tripflow.silver | quarantined duration_too_long            48
tripflow.silver | quarantined invalid_distance             253
tripflow.silver | quarantined negative_amount              137467
tripflow.silver | quarantined non_positive_duration        2959
tripflow.silver | quarantined pickup_outside_source_month  74
tripflow.gold   | gold.zone_hourly_demand written for ['2024-01', '2024-02', '2024-03']
tripflow.gold   | gold.daily_kpis written for ['2024-01', '2024-02', '2024-03']
tripflow.gold   | gold.top_routes written for ['2024-01', '2024-02', '2024-03']
tripflow        | run finished for nyc_tlc in 631s
```

## Why TripFlow

Trip data from taxis, ride-hailing, bike share and transit all has the same shape: a pickup,
a dropoff, two locations, a distance and a fare. It also has the same problems: schemas that
drift from month to month, duplicate records, impossible trips, and stray rows from other
periods. TripFlow solves these once, behind a **canonical trip model**, so onboarding a new
dataset is configuration, not code.

| Capability | How |
|---|---|
| **Config-driven datasets** | One YAML spec per dataset: files, download URLs, column mapping, quality limits |
| **Schema-drift-safe ingestion** | Files are read one at a time, cast to a stable schema with `try_cast`; unknown columns are kept in `_rescued_data` |
| **Data quality with quarantine** | Seven rules; failing rows land in `silver.trips_quarantine` with every reason, never silently dropped |
| **Idempotent by design** | `replaceWhere` per month in Bronze and Gold, `MERGE` on a deterministic `trip_id` in Silver: re-runs never duplicate |
| **Live surge detection** | Kafka → Structured Streaming with event-time windows, watermarks and `dropDuplicatesWithinWatermark`; zone demand compared live with the Gold baseline |
| **Demand forecasting** | Day-ahead pickups per zone with an MLlib GBT pipeline: leakage-free lag features, time-based validation against naive baselines, champion / challenger promotion in the MLflow registry |
| **Efficient Spark** | Broadcast joins for the zone dimension, partition-pruned MERGE, AQE, window functions for rankings |
| **Portable** | The same code writes Delta paths on S3-compatible storage locally, or Unity Catalog tables on Databricks |

## Architecture

```mermaid
flowchart LR
    SRC[Publisher<br/>monthly files] -->|download| L[(Landing)]
    SPEC[[conf/datasets/&lt;name&gt;.yaml]] -.-> B & S
    L --> B[Bronze<br/>raw, typed,<br/>one table per source]
    B --> S[Silver<br/>canonical trips,<br/>clean + de-duplicated]
    B -.->|failed rules| Q[Quarantine]
    S --> G[Gold<br/>zone demand, daily KPIs,<br/>top routes]
    G --> BI[BI / ML]
    K[(Kafka)] --> ST[Structured Streaming<br/>same mapping + rules]
    ST --> LV[Live zone demand<br/>+ surge alerts]
    G -.->|baseline| ST
    G --> ML[MLlib training<br/>MLflow registry]
    ML --> FC[Day-ahead forecast<br/>per zone]
```

Details and design decisions: [docs/architecture.md](docs/architecture.md) and
[docs/streaming.md](docs/streaming.md), [docs/forecasting.md](docs/forecasting.md).

## Quick start

Requirements: Docker Desktop with at least 6 GB of memory. Nothing else; Python, Java and
Spark all run in containers.

```powershell
# Windows (PowerShell)
.\tripflow.ps1 up
.\tripflow.ps1 run -d nyc_tlc --from 2024-01 --to 2024-03
```

```bash
# macOS / Linux
./tripflow.sh up
./tripflow.sh run -d nyc_tlc --from 2024-01 --to 2024-03
```

`run` downloads the files, then runs ingest → transform → aggregate. Three months of NYC
yellow and green taxi data (9.7 million rows) takes about 10 minutes on the default
single 2-core worker; raise `SPARK_WORKER_CORES` / `SPARK_WORKER_MEMORY` in `local/.env`
to go faster.

Query the results with `.\tripflow.ps1 sql`:

```sql
SELECT pu_borough, sum(trips) AS trips, round(sum(revenue)) AS revenue
FROM delta.`s3a://lakehouse/nyc_tlc/gold/zone_hourly_demand`
GROUP BY pu_borough ORDER BY trips DESC;
```

| UI | URL |
|---|---|
| Spark master | http://localhost:8080 |
| Running job | http://localhost:4040 |
| Spark history | http://localhost:18080 |
| Object storage | http://localhost:8888 |
| MLflow | http://localhost:5000 |
| Kafka (from the host) | `localhost:9094` |

## Commands

| Command | What it does |
|---|---|
| `datasets` | List and validate every spec in `conf/datasets/` |
| `download -d <ds> --from M --to M` | Fetch raw files into the landing zone (skips files already there) |
| `ingest -d <ds> [months]` | Landing → Bronze |
| `transform -d <ds> [months]` | Bronze → Silver (+ quarantine) |
| `aggregate -d <ds> [months]` | Silver → Gold |
| `run -d <ds> [months] [--no-download]` | All of the above |
| `stream -d <ds> [--available-now]` | Kafka → live tables and surge alerts, until stopped |
| `replay -d <ds> --day D [--start-hour H --hours N --speed X]` | Send a slice of landed history into Kafka in pickup order |
| `train -d <ds> [months] [--promote auto\|always\|never]` | Train the zone demand forecaster and register it in MLflow |
| `forecast -d <ds> [--as-of T] [--version N]` | Forecast the next 24 hours per zone with the `@champion` model |

Months are `--months 2024-01 2024-02` or `--from 2024-01 --to 2024-06`. Without them, each
stage processes everything available. `--sources yellow` limits a run to some sources.
Platform commands: `up`, `down`, `status`, `logs`, `test`, `sql`, `shell`.

## Live processing

```powershell
.\tripflow.ps1 stream -d nyc_tlc                       # terminal 1
.\tripflow.ps1 replay -d nyc_tlc --day 2024-01-17 --start-hour 7 --hours 2 --speed 120
```

```text
tripflow.stream | SURGE yellow Clinton West    37 trips (usual 11.8, x3.1) at 2024-01-17 08:45:00
tripflow.stream | nyc_tlc.zone_demand  batch 2  rows 5221  147 rows/s  watermark 2024-01-17T07:39:11
```

The replay sends two hours of the Wednesday morning rush in one minute. The stream maps and
validates events with the batch pipeline's own rules, counts trips per zone in 15-minute
event-time windows, and flags zones running at twice their usual demand for that weekday and
hour. How it works: [docs/streaming.md](docs/streaming.md).

## Demand forecasting

```powershell
.\tripflow.ps1 train -d nyc_tlc         # gold -> features -> GBT -> MLflow registry
.\tripflow.ps1 forecast -d nyc_tlc      # next 24 hours per zone -> ml.demand_forecast
```

```text
tripflow.ml.train | baseline same_hour_last_week  rmse 20.129  mae 9.192  wape 0.201
tripflow.ml.train | baseline same_weekhour_mean   rmse 18.473  mae 8.496  wape 0.186
tripflow.ml.train | max_depth=5  rmse 17.347  mae 7.967  wape 0.174  r2 0.951  (227s)
tripflow.ml.train | max_depth=7  rmse 17.851  mae 8.039  wape 0.176  r2 0.948  (273s)
tripflow          | nyc_tlc_demand_forecast version 2: validation rmse 17.347 (best naive
                    forecast, same_weekhour_mean: 18.473, 6.1% lower), wape 0.174; promoted to @champion
```

A day-ahead forecast of pickups for each busy zone, built only from data that exists when
the forecast is made. Each training is an MLflow run, with a nested run per hyperparameter
and three naive baselines. The new model version replaces `@champion` only if it beats the
current champion on the same validation hours. How it works and how well it does:
[docs/forecasting.md](docs/forecasting.md).

## Bring your own data

Add `conf/datasets/<name>.yaml`. TripFlow validates it on load, so mistakes surface before any
Spark job starts. A minimal spec for a CSV feed in kilometres:

```yaml
name: metro_cabs
title: Metro cab trips
zones:
  file: zones/zones.csv
  format: csv
  options: {header: "true"}
  columns: {location_id: zone_id, borough: district, zone: zone_name}
sources:
  cabs:
    format: csv
    options: {header: "true"}
    file: cabs/trips_{month}.csv
    url: https://data.example.org/cabs/trips_{month}.csv   # optional: enables `download`
    schema: {started: string, ended: string, from_zone: int, to_zone: int, km: double, fare_total: double}
    mapping:
      pickup_ts: {expr: "to_timestamp(started, 'dd/MM/yyyy HH:mm')"}
      dropoff_ts: {expr: "to_timestamp(ended, 'dd/MM/yyyy HH:mm')"}
      pu_location_id: from_zone
      do_location_id: to_zone
      trip_distance_mi: {expr: "km * 0.621371"}
      total_amount: fare_total
quality:
  max_trip_minutes: 300
```

Then `tripflow run -d metro_cabs`. The full reference is in [docs/datasets.md](docs/datasets.md).

## Data model

Tables are namespaced per dataset: `s3a://lakehouse/<dataset>/<layer>/<table>` locally,
`<catalog>.<dataset>_<layer>.<table>` on Databricks.

| Layer | Table | Grain | Re-run strategy |
|---|---|---|---|
| Bronze | `<source>_trips` | source row | `replaceWhere _source_month` |
| Bronze | `zones` | zone | overwrite |
| Silver | `zones` | zone | overwrite |
| Silver | `trips` | unique trip, partitioned by `pickup_month` | `MERGE` on `trip_id` |
| Silver | `trips_quarantine` | rejected row + `_dq_reasons` | `replaceWhere _source_month` |
| Gold | `zone_hourly_demand` | month × date × hour × source × pickup zone | `replaceWhere pickup_month` |
| Gold | `daily_kpis` | date × source | `replaceWhere pickup_month` |
| Gold | `top_routes` | month × source × route (top 50) | `replaceWhere pickup_month` |
| Stream | `trip_events` | event, with quality verdict | append |
| Stream | `zone_demand` | window × source × pickup zone | `MERGE` per micro-batch |
| Stream | `surge_alerts` | window × source × pickup zone | `MERGE` per micro-batch |
| ML | `demand_backtest` | validation hour × zone: actual vs predicted | overwrite per training |
| ML | `demand_forecast` | as-of × forecast hour × zone | `MERGE` on `as_of, forecast_ts, pu_location_id` |

## Project layout

```
conf/
  datasets/        dataset specs (nyc_tlc.yaml ships with TripFlow)
  environments/    local.yaml, databricks.yaml
tripflow/
  cli.py           command line
  dataset.py       spec parsing and validation
  canonical.py     the canonical trip model
  transforms/      pure DataFrame logic, unit tested
  pipeline/        bronze, silver, gold stages
  stream/          Kafka replayer and the Structured Streaming job
  ml/              forecaster training, MLflow registry, scoring
  io.py            Delta reads, writes and merges
local/             Docker Compose stack and Spark image
bin/               tripflow-submit (runs inside the cluster)
tests/             pytest suite on a local SparkSession with Delta
docs/              architecture, streaming, forecasting, dataset spec reference
```

## Development

```powershell
.\tripflow.ps1 test              # whole suite
.\tripflow.ps1 test -k quality   # a subset
```

Transforms are pure `DataFrame -> DataFrame` functions, tested on small in-memory frames.
Writes are tested against real Delta tables to prove re-runs are idempotent.

## Roadmap

- [x] Config-driven Bronze / Silver / Gold with data quality and quarantine
- [x] Streaming: Kafka + Structured Streaming with watermarks, de-duplication and surge alerts
- [x] Demand forecasting per zone with MLlib, tracked in MLflow
- [ ] Orchestration with Airflow and data-quality gates
- [ ] Serving layer and dashboards
- [ ] Databricks deployment: Asset Bundles, Auto Loader, Unity Catalog

## License

[MIT](LICENSE)
