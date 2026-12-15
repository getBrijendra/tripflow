"""Bronze stage: landed files -> Delta, one table per source plus the zone table.

Files are read one at a time, so months whose column types or casing differ never
conflict in one read. Each month is written with replaceWhere on _source_month: re-running
a month replaces it rather than appending a second copy.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import functions as F

from tripflow.dataset import DatasetSpec, SourceSpec
from tripflow.io import Lake
from tripflow.spark import get_logger
from tripflow.transforms.bronze import add_ingest_metadata, align_to_schema, to_struct

log = get_logger("tripflow.bronze")


def discover(landing_dir: str, source: SourceSpec, months: list[str] | None = None) -> list[tuple[str, str]]:
    """(month, path) for each landed file of a source, oldest first."""
    directory = Path(landing_dir) / Path(source.file).parent
    if not directory.is_dir():
        return []
    wanted = set(months or [])
    found = []
    for path in sorted(directory.iterdir()):
        match = source.file_regex.match(path.name)
        if match and (not wanted or match["month"] in wanted):
            found.append((match["month"], path.as_posix()))
    return found


def ingest_zones(lake: Lake, spec: DatasetSpec, landing_dir: str) -> bool:
    path = Path(landing_dir) / spec.zones.file
    if not path.exists():
        log.warning("zone file %s is missing", path)
        return False
    zones = (
        lake.spark.read.format(spec.zones.format)
        .options(**spec.zones.options)
        .load(path.as_posix())
        .withColumns({"_source_file": F.lit(path.name), "_ingested_at": F.current_timestamp()})
    )
    lake.write(zones, "bronze", "zones", mode="overwrite")
    log.info("bronze.zones <- %s", path.name)
    return True


def ingest_source(lake: Lake, source: SourceSpec, landing_dir: str, months: list[str] | None = None) -> list[str]:
    files = discover(landing_dir, source, months)
    if not files:
        log.warning("no landed files for source %s%s", source.name, f" in {months}" if months else "")
        return []
    schema = to_struct(source.schema)
    table = f"{source.name}_trips"
    for month, path in files:
        raw = lake.spark.read.format(source.format).options(**source.options).load(path)
        bronze = add_ingest_metadata(
            align_to_schema(raw, schema), source=source.name, source_file=Path(path).name, source_month=month
        )
        lake.write(
            bronze,
            "bronze",
            table,
            mode="overwrite",
            partition_by=["_source_month"],
            replace_where=f"_source_month = '{month}'",
        )
        log.info("bronze.%s <- %s", table, Path(path).name)
    return [month for month, _ in files]


def run(lake: Lake, spec: DatasetSpec, landing_dir: str, months: list[str] | None, sources: list[str]) -> list[str]:
    """Ingest the zone file and every selected source. Returns the months loaded."""
    ingest_zones(lake, spec, landing_dir)
    loaded: set[str] = set()
    for name in sources:
        loaded.update(ingest_source(lake, spec.sources[name], landing_dir, months))
    return sorted(loaded)
