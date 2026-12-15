"""Re-running a job must not duplicate data: check both write paths against real Delta tables."""

import pytest

from jobs.common.config import LakeConfig
from jobs.common.io import merge_into, read_table, write_table


@pytest.fixture
def cfg(tmp_path):
    return LakeConfig(env="test", landing_path=str(tmp_path / "landing"), storage_mode="path", lakehouse_path=str(tmp_path / "lake"))


def test_merge_is_idempotent_and_updates(spark, cfg):
    first = spark.createDataFrame([("a", "2024-01", 1.0), ("b", "2024-01", 2.0)], "trip_id string, pickup_month string, amount double")
    merge_into(first, cfg, "silver", "trips", keys=["trip_id"], partition_by=["pickup_month"])
    merge_into(first, cfg, "silver", "trips", keys=["trip_id"], partition_by=["pickup_month"])

    changed = spark.createDataFrame([("b", "2024-01", 9.0), ("c", "2024-01", 3.0)], "trip_id string, pickup_month string, amount double")
    metrics = merge_into(
        changed, cfg, "silver", "trips", keys=["trip_id"], target_filter="t.pickup_month IN ('2024-01')"
    )

    rows = {r.trip_id: r.amount for r in read_table(spark, cfg, "silver", "trips").collect()}
    assert rows == {"a": 1.0, "b": 9.0, "c": 3.0}
    assert metrics["numTargetRowsInserted"] == "1"
    assert metrics["numTargetRowsUpdated"] == "1"


def test_replace_where_rewrites_only_one_month(spark, cfg):
    def month(m, n):
        return spark.createDataFrame([(m, i) for i in range(n)], "_source_month string, v int")

    for m in ("2024-01", "2024-02"):
        write_table(month(m, 3), cfg, "bronze", "t", partition_by=["_source_month"], replace_where=f"_source_month = '{m}'")
    write_table(month("2024-01", 5), cfg, "bronze", "t", partition_by=["_source_month"], replace_where="_source_month = '2024-01'")

    counts = {r[0]: r[1] for r in read_table(spark, cfg, "bronze", "t").groupBy("_source_month").count().collect()}
    assert counts == {"2024-01": 5, "2024-02": 3}


def test_config_table_refs():
    path_cfg = LakeConfig(env="l", landing_path="/x", storage_mode="path", lakehouse_path="s3a://lakehouse/")
    uc_cfg = LakeConfig(env="d", landing_path="/Volumes/x", storage_mode="catalog", catalog="mobility")

    assert path_cfg.table("silver", "trips") == "s3a://lakehouse/silver/trips"
    assert uc_cfg.table("silver", "trips") == "mobility.silver.trips"
    with pytest.raises(ValueError):
        LakeConfig(env="bad", landing_path="/x", storage_mode="catalog")
