# Dataset spec reference

A dataset spec (`conf/datasets/<name>.yaml`) is everything TripFlow needs to process a
trip dataset. Specs are validated when loaded; run `tripflow datasets` to check them all.

## Top level

| Key | Required | Meaning |
|---|---|---|
| `name` | yes | `lower_snake_case`, must match the file name. Used to namespace tables and the landing folder |
| `title` | no | Human-readable name |
| `homepage` | no | Where the data comes from |
| `zones` | yes | The location dimension |
| `sources` | yes | One or more trip feeds |
| `quality` | no | Limits for the data-quality rules |

## `zones`

| Key | Meaning |
|---|---|
| `file` | Path under `<landing>/<dataset>/` |
| `format` | Any Spark reader format: `csv`, `parquet`, `json`, ... |
| `options` | Reader options, e.g. `header: "true"` |
| `columns` | Canonical zone column → raw column. `location_id` is required; `borough`, `zone`, `service_zone` are optional |
| `url` | Optional download URL |

## `sources.<name>`

| Key | Meaning |
|---|---|
| `format`, `options` | Spark reader format and options |
| `file` | Path template under `<landing>/<dataset>/`; must contain `{month}` (YYYY-MM) |
| `url` | Optional download URL template with `{month}` |
| `schema` | Raw columns kept in Bronze and their types: `int`, `long`, `double`, `string`, `boolean`, `date`, `timestamp`. Names are matched case-insensitively |
| `mapping` | Canonical column → raw column name, `{expr: <Spark SQL>}`, or `null` |

Raw values are cast with `try_cast`: a value that cannot be converted becomes null and is
caught by the quality rules rather than failing the run. Columns in a file that the schema
does not list are kept as JSON in `_rescued_data`.

## Canonical trip model

Required: `pickup_ts`, `dropoff_ts`, `pu_location_id`, `do_location_id`, `trip_distance_mi`,
`total_amount`.

Optional: `vendor_id`, `passenger_count`, `ratecode_id`, `payment_type`, `trip_type`,
`store_and_fwd`, `fare_amount`, `extra`, `mta_tax`, `tip_amount`, `tolls_amount`,
`improvement_surcharge`, `congestion_surcharge`, `airport_fee`, `cbd_congestion_fee`,
`ehail_fee`.

Derived by TripFlow: `trip_id`, `source`, `pickup_date`, `pickup_month`, `pickup_hour`,
`trip_duration_min`, and the zone names for both ends of the trip.

Use expressions for unit or format conversions, e.g. `{expr: "km * 0.621371"}` or
`{expr: "to_timestamp(start_time, 'MM/dd/yyyy hh:mm:ss a')"}`.

## `quality`

| Key | Default | Rule |
|---|---|---|
| `max_trip_minutes` | 1440 | `duration_too_long` |
| `max_trip_miles` | 500 | `invalid_distance` |
| `location_id_min` / `location_id_max` | 1 / 10⁹ | `invalid_location` |

The other rules always apply: `missing_timestamps`, `non_positive_duration`,
`pickup_outside_source_month` and `negative_amount`.

## Sharing YAML between sources

Sources with similar layouts can share a mapping with YAML anchors, as `nyc_tlc.yaml` does
for the yellow and green feeds:

```yaml
yellow:
  mapping: &tlc_mapping
    pickup_ts: tpep_pickup_datetime
    ...
green:
  mapping:
    <<: *tlc_mapping
    pickup_ts: lpep_pickup_datetime   # override
    airport_fee: null                 # not in this feed
```
