from __future__ import annotations

from datetime import datetime

import pytest

from tripflow.dataset import load_dataset
from tripflow.transforms.bronze import add_ingest_metadata, align_to_schema, to_struct


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("tripflow-tests")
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


@pytest.fixture(scope="session")
def nyc():
    return load_dataset("nyc_tlc")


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
    "airport_fee": 0.0,
    "cbd_congestion_fee": None,
}


@pytest.fixture
def yellow_bronze(spark, nyc):
    """Factory: yellow bronze rows from defaults plus per-row overrides."""
    source = nyc.sources["yellow"]
    schema = to_struct(source.schema)

    def make(*overrides: dict, month: str = "2024-01"):
        rows = [{**YELLOW_DEFAULTS, **o} for o in (overrides or ({},))]
        df = spark.createDataFrame([tuple(r[f.name] for f in schema.fields) for r in rows], schema)
        return add_ingest_metadata(
            align_to_schema(df, schema), source="yellow", source_file=f"yellow_tripdata_{month}.parquet", source_month=month
        )

    return make
