"""Environment config: the same job code runs locally (Delta paths) or on Databricks (Unity Catalog)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
CONF_DIR = REPO_ROOT / "conf"

PATH_MODE = "path"
CATALOG_MODE = "catalog"


@dataclass(frozen=True)
class LakeConfig:
    env: str
    landing_path: str
    storage_mode: str
    lakehouse_path: str | None = None
    catalog: str | None = None

    def __post_init__(self) -> None:
        if self.storage_mode == PATH_MODE and not self.lakehouse_path:
            raise ValueError("storage.mode 'path' needs storage.lakehouse_path")
        if self.storage_mode == CATALOG_MODE and not self.catalog:
            raise ValueError("storage.mode 'catalog' needs storage.catalog")
        if self.storage_mode not in (PATH_MODE, CATALOG_MODE):
            raise ValueError(f"unknown storage.mode {self.storage_mode!r}")

    @property
    def uses_paths(self) -> bool:
        return self.storage_mode == PATH_MODE

    def table(self, layer: str, name: str) -> str:
        """Delta path (local) or three-part table name (Databricks)."""
        if self.uses_paths:
            return f"{self.lakehouse_path.rstrip('/')}/{layer}/{name}"
        return f"{self.catalog}.{layer}.{name}"

    def landing(self, *parts: str) -> str:
        return "/".join([self.landing_path.rstrip("/"), *parts])


def load_config(env: str | None = None) -> LakeConfig:
    env = env or os.environ.get("LAKE_ENV", "local")
    path = CONF_DIR / f"{env}.yaml"
    if not path.exists():
        raise FileNotFoundError(f"no config for env {env!r} at {path}")
    raw = yaml.safe_load(path.read_text())
    storage = raw.get("storage", {})
    return LakeConfig(
        env=raw.get("env", env),
        landing_path=raw["landing_path"],
        storage_mode=storage.get("mode", PATH_MODE),
        lakehouse_path=storage.get("lakehouse_path"),
        catalog=storage.get("catalog"),
    )
