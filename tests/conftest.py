from __future__ import annotations

from datetime import datetime

import pytest
from pyspark.sql import DataFrame, SparkSession

from jobs.common.schemas import BRONZE_TRIP_SCHEMAS
from jobs.transforms.bronze import add_ingest_metadata, align_to_schema


@pytest.fixture(scope="session")
def spark(tmp_path_factory) -> SparkSession:
    session = (
        SparkSession.builder.master("local[2]")
        .appName("tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.eventLog.enabled", "false")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .getOrCreate()
    )
    yield session
    session.stop()


YELLOW_DEFAULTS = {
    "vendorid": 2,
    "tpep_pickup_datetime": datetime(2024, 1, 15, 8, 0, 0),
    "tpep_dropoff_datetime": datetime(2024, 1, 15, 8, 20, 0),
    "passenger_count": 1.0,
    "trip_distance": 3.2,
    "ratecodeid": 1.0,
    "store_and_fwd_flag": "N",
    "pulocationid": 161,
    "dolocationid": 237,
    "payment_type": 1,
    "fare_amount": 17.0,
    "extra": 0.0,
    "mta_tax": 0.5,
    "tip_amount": 4.0,
    "tolls_amount": 0.0,
    "improvement_surcharge": 1.0,
    "total_amount": 25.0,
    "congestion_surcharge": 2.5,
    "cbd_congestion_fee": None,
    "airport_fee": 0.0,
}


@pytest.fixture
def yellow_bronze(spark):
    """Factory: yellow bronze rows built from defaults plus per-row overrides."""

    def make(*overrides: dict, month: str = "2024-01") -> DataFrame:
        schema = BRONZE_TRIP_SCHEMAS["yellow"]
        rows = [{**YELLOW_DEFAULTS, **o} for o in (overrides or ({},))]
        df = spark.createDataFrame([tuple(r[f.name] for f in schema.fields) for r in rows], schema)
        return add_ingest_metadata(
            align_to_schema(df, schema),
            service="yellow",
            source_file=f"yellow_tripdata_{month}.parquet",
            source_month=month,
        )

    return make
