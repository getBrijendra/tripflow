# Demand forecasting

`tripflow train` learns how many pickups each busy zone will see in each of the next 24
hours. `tripflow forecast` writes those forecasts to `ml.demand_forecast`. Models are Spark
MLlib pipelines, and every run, metric and model version lives in MLflow.

```powershell
.\tripflow.ps1 train -d nyc_tlc                 # gold history -> MLflow run -> registered model
.\tripflow.ps1 forecast -d nyc_tlc              # next 24 hours after the last hour in gold
.\tripflow.ps1 forecast -d nyc_tlc --as-of 2024-03-24T23:00   # a past point, to compare with actuals
```

MLflow UI: http://localhost:5000 (experiment `tripflow/<dataset>-demand_forecast`).

## Results on NYC TLC, January to March 2024

102 zones (those averaging at least one pickup an hour), validated on the last two weeks of
March (34,272 zone-hours), day-ahead:

| Forecast | RMSE | MAE | WAPE |
|---|---|---|---|
| Same hour, 7-day average | 29.58 | 13.17 | 0.288 |
| Same hour last week | 20.13 | 9.19 | 0.201 |
| Same weekday and hour, all earlier weeks | 18.47 | 8.50 | 0.186 |
| **GBT, max_depth 5** (champion) | **17.35** | **7.97** | **0.174** |
| GBT, max_depth 7 | 17.85 | 8.04 | 0.176 |

The model is 6% better than the strongest naive forecast and 14% better than last week's
value. The weekday-hour average carries most of the signal (about 80% of the feature
importance); the model's gain comes from adjusting it with recent levels and calendar effects.

Two things moved the needle while building this, both visible as runs in MLflow:

- **`max_bins` 32 → 128** (RMSE 18.76 → 17.35, and faster). Busy zones see hundreds of
  pickups an hour; 32 split candidates per feature quantised them into steps of about 20 trips.
- **An expanding weekday-hour average** as a feature *and* as a baseline. Without it the
  model only just beat last week's value (19.86 vs 20.13). Comparing against the weaker
  baseline alone would have made it look better than it was.

A forecast made as of Sunday 24 March 23:00 for the next 24 hours, scored against what
actually happened (all 102 zones, every hour, missing hours counted as zero):

| Hours ahead | MAE (trips) |
|---|---|
| 1–5 (night) | 2.72 |
| 6–11 | 6.09 |
| 12–17 | 8.21 |
| 18–23 | 12.25 |

The error grows through the day because volumes grow. Over the whole day the model
forecast 103k trips against 92k actual, about 12% high.

## Flow

```mermaid
flowchart LR
    G[gold.zone_hourly_demand] --> D[dense zone x hour grid<br/>missing hours = 0]
    D --> F[lag + calendar features<br/>only data >= horizon old]
    F -->|all but last N days| T[fit GBT per max_depth<br/>nested MLflow runs]
    F -->|last N days| V[validate]
    T --> V --> R[(MLflow registry<br/>version n)]
    R -->|beats @champion<br/>on the same rows?| C[@champion]
    V --> BT[ml.demand_backtest]
    C --> P[tripflow forecast] --> FC[ml.demand_forecast]
```

## Design decisions

**Direct forecast, no leakage by construction.** The row for hour *t* carries only values
seen at least `horizon_hours` before *t*:

| Feature | Meaning (horizon 24) |
|---|---|
| `lag_recent` | trips at t − 24 h |
| `lag_day` | same hour on the latest whole day available |
| `lag_week`, `lag_2week` | same hour one and two weeks earlier |
| `weekhour_mean` | average of this weekday and hour over all earlier weeks (expanding window) |
| `lag_week_scaled` | `lag_week` × (last 24 h ÷ the same 24 h a week before): this week's level on last week's shape |
| `mean_recent_24` | average of the 24 hours ending at t − 24 h |
| `same_hour_mean_7d` | average of the same hour over the 7 latest available days |
| `hour`, `dow`, `is_weekend`, `pu_borough` | calendar and place |

One model therefore predicts every hour of the next day from the data that exists when the
forecast is made, with no recursive feeding of its own predictions. The split is by time
(the last `validation_days` are held out), never random, so validation imitates real use.

**Dense grid.** Gold only has rows for hours with trips. An hour without trips is a real
observation, so the series is expanded to every zone × hour, with zeros, before any lag is
taken. Otherwise `lag(24)` would silently point at the wrong hour. Zones averaging fewer
than `min_daily_trips` are not forecast.

**Baselines first.** Every run logs three naive forecasts on the same validation rows: *same
hour last week*, *same hour, 7-day average*, and *same weekday and hour, averaged over every
earlier week*. A model is only worth deploying by how much it beats the best of them, and
`rmse_vs_best_baseline` records exactly that. (The weekly average is a much harder bar than
last week's value; comparing only to the weaker baseline would flatter the model.)

**Champion / challenger.** Each training registers a new model version. The current
`@champion` is then scored on *this* run's validation rows, so both models are compared on
the same data, and the alias moves only if the challenger wins (`--promote auto`). Use
`always` or `never` to override. `tripflow forecast` always loads `@champion` unless
`--version` is given, so promotion is the deploy step.

**Forecast history.** `ml.demand_forecast` keeps each forecast with its `as_of` time
(MERGE on `as_of, forecast_ts, pu_location_id`). Re-running the same as-of time replaces it.
Later forecasts are added next to it, so forecast accuracy can be measured once the actuals land:

```sql
-- Forecast error by how far ahead, for every forecast whose hours have actuals.
-- Gold has no row for an hour without trips, so a missing actual counts as 0.
WITH actual AS (
  SELECT pu_location_id, timestamp(pickup_date) + make_interval(0,0,0,0,pickup_hour,0,0) AS ts,
         sum(trips) AS trips
  FROM delta.`s3a://lakehouse/nyc_tlc/gold/zone_hourly_demand` GROUP BY 1, 2)
SELECT f.hours_ahead DIV 6 * 6 AS from_hour, count(*) AS forecasts,
       round(avg(abs(f.predicted_trips - coalesce(a.trips, 0))), 2) AS mae
FROM delta.`s3a://lakehouse/nyc_tlc/ml/demand_forecast` f
LEFT JOIN actual a ON a.pu_location_id = f.pu_location_id AND a.ts = f.forecast_ts
WHERE f.forecast_ts <= (SELECT max(ts) FROM actual)
GROUP BY 1 ORDER BY 1;
```

**Same code locally and on Databricks.** Only `conf/environments/<env>.yaml` changes:

| | Local | Databricks |
|---|---|---|
| Tracking | MLflow server in Docker (SQLite) | workspace MLflow |
| Registry | MLflow registry, `nyc_tlc_demand_forecast` | Unity Catalog, `tripflow.nyc_tlc_ml.demand_forecast` |
| Model staging | a Docker volume shared by driver and executors | a UC volume |

The model is logged with a signature, which Unity Catalog requires.

## Tables

| Table | Grain | Written by |
|---|---|---|
| `ml.demand_backtest` | validation hour × zone: actual, predicted, last week | `train` (overwrite) |
| `ml.demand_forecast` | as-of × forecast hour × zone | `forecast` (MERGE) |

## Tuning

All settings are in the dataset spec:

```yaml
forecast:
  horizon_hours: 24      # 1..168
  validation_days: 14
  min_daily_trips: 24
  max_iter: 60
  step_size: 0.1
  max_bins: 128          # GBT split candidates; 32 quantises busy zones too coarsely
  max_depth: [5, 7]      # each one is a nested MLflow run
```
