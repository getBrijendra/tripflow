"""Re-running a stage must not duplicate data: check both write paths on real Delta tables."""

import pytest

from tripflow.config import EnvConfig
from tripflow.io import Lake, sql_in_list


@pytest.fixture
def lake(spark, tmp_path):
    env = EnvConfig(env="test", landing_path=str(tmp_path / "landing"), storage_mode="path", lakehouse_path=str(tmp_path / "lake"))
    return Lake(spark, env, "demo")


SCHEMA = "trip_id string, pickup_month string, amount double"


def test_merge_is_idempotent_and_updates(spark, lake):
    first = spark.createDataFrame([("a", "2024-01", 1.0), ("b", "2024-01", 2.0)], SCHEMA)
    lake.merge(first, "silver", "trips", keys=["trip_id"], partition_by=["pickup_month"])
    lake.merge(first, "silver", "trips", keys=["trip_id"], partition_by=["pickup_month"])

    changed = spark.createDataFrame([("b", "2024-01", 9.0), ("c", "2024-01", 3.0)], SCHEMA)
    metrics = lake.merge(changed, "silver", "trips", keys=["trip_id"], target_filter="t.pickup_month IN ('2024-01')")

    assert {r.trip_id: r.amount for r in lake.read("silver", "trips").collect()} == {"a": 1.0, "b": 9.0, "c": 3.0}
    assert metrics["numTargetRowsInserted"] == "1"
    assert metrics["numTargetRowsUpdated"] == "1"


def test_replace_where_rewrites_only_one_month(spark, lake):
    def month(m, n):
        return spark.createDataFrame([(m, i) for i in range(n)], "_source_month string, v int")

    for m in ("2024-01", "2024-02"):
        lake.write(month(m, 3), "bronze", "t", partition_by=["_source_month"], replace_where=f"_source_month = '{m}'")
    lake.write(month("2024-01", 5), "bronze", "t", partition_by=["_source_month"], replace_where="_source_month = '2024-01'")

    counts = {r[0]: r[1] for r in lake.read("bronze", "t").groupBy("_source_month").count().collect()}
    assert counts == {"2024-01": 5, "2024-02": 3}


def test_table_refs_are_namespaced_by_dataset():
    path_env = EnvConfig(env="l", landing_path="/x", storage_mode="path", lakehouse_path="s3a://lakehouse/")
    uc_env = EnvConfig(env="d", landing_path="/Volumes/x", storage_mode="catalog", catalog="tripflow")

    assert path_env.table("nyc_tlc", "silver", "trips") == "s3a://lakehouse/nyc_tlc/silver/trips"
    assert uc_env.table("nyc_tlc", "silver", "trips") == "tripflow.nyc_tlc_silver.trips"
    assert path_env.landing("nyc_tlc", "zones", "z.csv") == "/x/nyc_tlc/zones/z.csv"
    with pytest.raises(ValueError):
        EnvConfig(env="bad", landing_path="/x", storage_mode="catalog")


def test_sql_in_list_escapes_quotes():
    assert sql_in_list(["2024-01", "o'brien"]) == "'2024-01', 'o''brien'"
