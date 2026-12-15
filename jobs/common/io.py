"""Delta table reads and writes that work with both path-based and catalog tables."""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

from jobs.common.config import LakeConfig


def _ensure_schema(spark: SparkSession, cfg: LakeConfig, layer: str) -> None:
    if not cfg.uses_paths:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.catalog}.{layer}")


def table_exists(spark: SparkSession, cfg: LakeConfig, layer: str, name: str) -> bool:
    ref = cfg.table(layer, name)
    if cfg.uses_paths:
        return DeltaTable.isDeltaTable(spark, ref)
    return spark.catalog.tableExists(ref)


def delta_table(spark: SparkSession, cfg: LakeConfig, layer: str, name: str) -> DeltaTable:
    ref = cfg.table(layer, name)
    return DeltaTable.forPath(spark, ref) if cfg.uses_paths else DeltaTable.forName(spark, ref)


def read_table(spark: SparkSession, cfg: LakeConfig, layer: str, name: str) -> DataFrame:
    ref = cfg.table(layer, name)
    if cfg.uses_paths:
        return spark.read.format("delta").load(ref)
    return spark.table(ref)


def write_table(
    df: DataFrame,
    cfg: LakeConfig,
    layer: str,
    name: str,
    *,
    mode: str = "overwrite",
    partition_by: list[str] | None = None,
    replace_where: str | None = None,
) -> None:
    """Write a Delta table. With replace_where, only the matching slice is overwritten,
    which makes re-running a job for the same partition safe."""
    _ensure_schema(df.sparkSession, cfg, layer)
    writer = df.write.format("delta").mode(mode)
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    if replace_where:
        writer = writer.option("replaceWhere", replace_where)
    ref = cfg.table(layer, name)
    if cfg.uses_paths:
        writer.save(ref)
    else:
        writer.saveAsTable(ref)


def merge_into(
    df: DataFrame,
    cfg: LakeConfig,
    layer: str,
    name: str,
    *,
    keys: list[str],
    partition_by: list[str] | None = None,
    target_filter: str | None = None,
) -> dict[str, str]:
    """Upsert df into a Delta table on keys; creates the table on first run.

    target_filter (e.g. "t.pickup_month IN ('2024-01')") limits which target partitions
    the MERGE scans. Returns the Delta operation metrics of the write.
    """
    spark = df.sparkSession
    if not table_exists(spark, cfg, layer, name):
        write_table(df, cfg, layer, name, mode="overwrite", partition_by=partition_by)
    else:
        condition = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        if target_filter:
            condition = f"{target_filter} AND {condition}"
        (
            delta_table(spark, cfg, layer, name)
            .alias("t")
            .merge(df.alias("s"), condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    last = delta_table(spark, cfg, layer, name).history(1).select("operationMetrics").first()
    return dict(last[0] or {})
