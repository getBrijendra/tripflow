"""Delta table access for one dataset, for path-based (local) and catalog (Databricks) tables."""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

from tripflow.config import EnvConfig


class Lake:
    def __init__(self, spark: SparkSession, env: EnvConfig, dataset: str):
        self.spark = spark
        self.env = env
        self.dataset = dataset

    def ref(self, layer: str, name: str) -> str:
        return self.env.table(self.dataset, layer, name)

    def exists(self, layer: str, name: str) -> bool:
        ref = self.ref(layer, name)
        if self.env.uses_paths:
            return DeltaTable.isDeltaTable(self.spark, ref)
        return self.spark.catalog.tableExists(ref)

    def delta(self, layer: str, name: str) -> DeltaTable:
        ref = self.ref(layer, name)
        return DeltaTable.forPath(self.spark, ref) if self.env.uses_paths else DeltaTable.forName(self.spark, ref)

    def read(self, layer: str, name: str) -> DataFrame:
        ref = self.ref(layer, name)
        return self.spark.read.format("delta").load(ref) if self.env.uses_paths else self.spark.table(ref)

    def write(
        self,
        df: DataFrame,
        layer: str,
        name: str,
        *,
        mode: str = "overwrite",
        partition_by: list[str] | None = None,
        replace_where: str | None = None,
    ) -> None:
        """Write a Delta table. With replace_where only the matching slice is overwritten,
        so re-running for the same partitions is safe."""
        if not self.env.uses_paths:
            self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.env.catalog}.{self.env.schema(self.dataset, layer)}")
        writer = df.write.format("delta").mode(mode)
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        if replace_where:
            writer = writer.option("replaceWhere", replace_where)
        ref = self.ref(layer, name)
        writer.save(ref) if self.env.uses_paths else writer.saveAsTable(ref)

    def start_stream(self, writer, layer: str, name: str):
        """Start a DataStreamWriter into a Delta table of this dataset."""
        ref = self.ref(layer, name)
        if self.env.uses_paths:
            return writer.start(ref)
        self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.env.catalog}.{self.env.schema(self.dataset, layer)}")
        return writer.toTable(ref)

    def merge(
        self,
        df: DataFrame,
        layer: str,
        name: str,
        *,
        keys: list[str],
        partition_by: list[str] | None = None,
        target_filter: str | None = None,
    ) -> dict[str, str]:
        """Upsert df on keys (creating the table on first run) and return the Delta metrics.

        target_filter (e.g. "t.pickup_month IN ('2024-01')") limits the target partitions
        the MERGE scans and rewrites.
        """
        if not self.exists(layer, name):
            self.write(df, layer, name, partition_by=partition_by)
        else:
            condition = " AND ".join(f"t.{k} = s.{k}" for k in keys)
            if target_filter:
                condition = f"{target_filter} AND {condition}"
            (
                self.delta(layer, name)
                .alias("t")
                .merge(df.alias("s"), condition)
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
        return self.last_metrics(layer, name)

    def last_metrics(self, layer: str, name: str) -> dict[str, str]:
        row = self.delta(layer, name).history(1).select("operationMetrics").first()
        return dict(row[0] or {})


def sql_in_list(values: list[str]) -> str:
    """Quote already-validated values for an IN (...) predicate."""
    return ", ".join("'" + v.replace("'", "''") + "'" for v in values)
