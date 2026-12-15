"""Dataset specs: conf/datasets/<name>.yaml, validated into typed objects."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from tripflow import canonical
from tripflow.config import CONF_DIR

_NAME = re.compile(r"^[a-z][a-z0-9_]*$")


class SpecError(ValueError):
    pass


@dataclass(frozen=True)
class SourceSpec:
    name: str
    format: str
    file: str  # path template under the dataset's landing dir, with {month}
    schema: dict[str, str]  # raw column -> type name
    mapping: dict[str, str | dict | None]  # canonical column -> raw column | {expr: ...} | None
    url: str | None = None
    options: dict[str, str] = field(default_factory=dict)

    def file_for(self, month: str) -> str:
        return self.file.format(month=month)

    def url_for(self, month: str) -> str | None:
        return self.url.format(month=month) if self.url else None

    @property
    def file_regex(self) -> re.Pattern:
        name = Path(self.file).name
        pattern = re.escape(name).replace(re.escape("{month}"), r"(?P<month>\d{4}-\d{2})")
        return re.compile(f"^{pattern}$")


@dataclass(frozen=True)
class ZonesSpec:
    file: str
    format: str
    columns: dict[str, str]  # canonical -> raw
    url: str | None = None
    options: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class QualitySpec:
    max_trip_minutes: float = 24 * 60
    max_trip_miles: float = 500
    location_id_min: int = 1
    location_id_max: int = 10**9


@dataclass(frozen=True)
class StreamingSpec:
    window_minutes: int = 15
    watermark_minutes: int = 30
    surge_ratio: float = 2.0  # alert when a window has this many times its usual trips
    surge_min_trips: int = 20  # ...and at least this many trips, so quiet zones stay quiet


@dataclass(frozen=True)
class ForecastSpec:
    horizon_hours: int = 24  # each forecast uses only data at least this many hours old
    validation_days: int = 14  # the most recent days are held out to score models
    min_daily_trips: float = 24  # zones with fewer trips per day on average are not forecast
    max_iter: int = 60  # boosting rounds
    step_size: float = 0.1
    max_bins: int = 128  # split candidates per feature; trip counts span 0..1000+
    max_depth: tuple[int, ...] = (5, 7)  # each is tried; the best on validation is kept

    def __post_init__(self) -> None:
        if not 1 <= self.horizon_hours <= 168:
            raise SpecError("forecast.horizon_hours must be between 1 and 168")
        if self.validation_days < 1:
            raise SpecError("forecast.validation_days must be at least 1")
        if not self.max_depth:
            raise SpecError("forecast.max_depth needs at least one value")


@dataclass(frozen=True)
class DatasetSpec:
    name: str
    title: str
    sources: dict[str, SourceSpec]
    zones: ZonesSpec
    quality: QualitySpec
    homepage: str | None = None
    streaming: StreamingSpec = field(default_factory=StreamingSpec)
    forecast: ForecastSpec = field(default_factory=ForecastSpec)


def _check_types(where: str, schema: dict[str, str]) -> None:
    for column, dtype in schema.items():
        if dtype not in canonical.TYPES:
            raise SpecError(f"{where}: column {column!r} has unknown type {dtype!r} (use {sorted(canonical.TYPES)})")


def _parse_source(dataset: str, name: str, raw: dict) -> SourceSpec:
    where = f"{dataset}.sources.{name}"
    if not _NAME.match(name):
        raise SpecError(f"{where}: source names must be lower_snake_case")
    for key in ("format", "file", "schema", "mapping"):
        if key not in raw:
            raise SpecError(f"{where}: missing {key!r}")
    if "{month}" not in raw["file"]:
        raise SpecError(f"{where}: file must contain {{month}}")

    schema = {str(k).lower(): v for k, v in raw["schema"].items()}
    _check_types(where, schema)
    mapping = dict(raw["mapping"])

    unknown = sorted(set(mapping) - set(canonical.TRIP_FIELDS))
    if unknown:
        raise SpecError(f"{where}: mapping has non-canonical columns {unknown}")
    missing = [c for c in canonical.REQUIRED_TRIP_FIELDS if not mapping.get(c)]
    if missing:
        raise SpecError(f"{where}: mapping must provide {missing}")
    for target, source in mapping.items():
        if isinstance(source, str) and source.lower() not in schema:
            raise SpecError(f"{where}: mapping {target} -> {source!r} is not in the schema")
        if isinstance(source, dict) and "expr" not in source:
            raise SpecError(f"{where}: mapping {target} must be a column name or {{expr: ...}}")

    return SourceSpec(
        name=name,
        format=raw["format"],
        file=raw["file"],
        schema=schema,
        mapping={k: (v.lower() if isinstance(v, str) else v) for k, v in mapping.items()},
        url=raw.get("url"),
        options={k: str(v) for k, v in (raw.get("options") or {}).items()},
    )


def parse_dataset(raw: dict) -> DatasetSpec:
    name = raw.get("name", "")
    if not _NAME.match(name):
        raise SpecError(f"dataset name {name!r} must be lower_snake_case")
    if not raw.get("sources"):
        raise SpecError(f"{name}: needs at least one source")
    zones = raw.get("zones") or {}
    if not {"file", "format", "columns"} <= set(zones):
        raise SpecError(f"{name}.zones: needs file, format and columns")
    if "location_id" not in zones["columns"]:
        raise SpecError(f"{name}.zones.columns: must map location_id")

    return DatasetSpec(
        name=name,
        title=raw.get("title", name),
        homepage=raw.get("homepage"),
        sources={k: _parse_source(name, k, v) for k, v in raw["sources"].items()},
        zones=ZonesSpec(
            file=zones["file"],
            format=zones["format"],
            columns=dict(zones["columns"]),
            url=zones.get("url"),
            options={k: str(v) for k, v in (zones.get("options") or {}).items()},
        ),
        quality=QualitySpec(**(raw.get("quality") or {})),
        streaming=StreamingSpec(**(raw.get("streaming") or {})),
        forecast=_parse_forecast(name, raw.get("forecast") or {}),
    )


def _parse_forecast(dataset: str, raw: dict) -> ForecastSpec:
    raw = dict(raw)
    if "max_depth" in raw:
        depths = raw["max_depth"]
        raw["max_depth"] = tuple(depths) if isinstance(depths, list) else (depths,)
    try:
        return ForecastSpec(**raw)
    except TypeError as err:
        raise SpecError(f"{dataset}.forecast: {err}") from None


def datasets_dir() -> Path:
    return CONF_DIR / "datasets"


def list_datasets() -> list[str]:
    return sorted(p.stem for p in datasets_dir().glob("*.yaml"))


def load_dataset(name: str) -> DatasetSpec:
    path = datasets_dir() / f"{name}.yaml"
    if not path.exists():
        raise SpecError(f"unknown dataset {name!r}; available: {', '.join(list_datasets()) or 'none'}")
    spec = parse_dataset(yaml.safe_load(path.read_text()))
    if spec.name != name:
        raise SpecError(f"{path.name}: name {spec.name!r} must match the file name")
    return spec
