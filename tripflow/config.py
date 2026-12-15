"""Environment config: where raw files land and where tables live.

The same code runs locally (Delta tables by path) and on Databricks (Unity Catalog tables).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
CONF_DIR = Path(os.environ.get("TRIPFLOW_CONF_DIR", REPO_ROOT / "conf"))

PATH_MODE = "path"
CATALOG_MODE = "catalog"


@dataclass(frozen=True)
class EnvConfig:
    env: str
    landing_path: str
    storage_mode: str
    lakehouse_path: str | None = None
    catalog: str | None = None
    checkpoints_path: str | None = None
    kafka_bootstrap: str | None = None
    kafka_options: dict[str, str] = field(default_factory=dict)
    mlflow_tracking_uri: str | None = None
    mlflow_registry_uri: str | None = None
    mlflow_experiment_root: str = "tripflow"
    ml_tmp_path: str | None = None

    def __post_init__(self) -> None:
        if self.storage_mode not in (PATH_MODE, CATALOG_MODE):
            raise ValueError(f"unknown storage.mode {self.storage_mode!r}")
        if self.storage_mode == PATH_MODE and not self.lakehouse_path:
            raise ValueError("storage.mode 'path' needs storage.lakehouse_path")
        if self.storage_mode == CATALOG_MODE and not self.catalog:
            raise ValueError("storage.mode 'catalog' needs storage.catalog")

    @property
    def uses_paths(self) -> bool:
        return self.storage_mode == PATH_MODE

    def table(self, dataset: str, layer: str, name: str) -> str:
        """Delta path (local) or three-part table name (Databricks)."""
        if self.uses_paths:
            return f"{self.lakehouse_path.rstrip('/')}/{dataset}/{layer}/{name}"
        return f"{self.catalog}.{self.schema(dataset, layer)}.{name}"

    def schema(self, dataset: str, layer: str) -> str:
        return f"{dataset}_{layer}"

    def checkpoint(self, dataset: str, query: str) -> str:
        """Streaming checkpoint location; defaults to a folder next to the tables."""
        base = self.checkpoints_path or (self.lakehouse_path and f"{self.lakehouse_path.rstrip('/')}/_checkpoints")
        if not base:
            raise ValueError("set checkpoints_path in the environment config to run streams")
        return f"{base.rstrip('/')}/{dataset}/{query}"

    def model_name(self, dataset: str, model: str) -> str:
        """Registered model name: plain locally, <catalog>.<dataset>_ml.<model> in Unity Catalog."""
        if self.uses_paths:
            return f"{dataset}_{model}"
        return f"{self.catalog}.{self.schema(dataset, 'ml')}.{model}"

    def experiment(self, dataset: str, model: str) -> str:
        return f"{self.mlflow_experiment_root.rstrip('/')}/{dataset}-{model}"

    def landing(self, dataset: str, *parts: str) -> str:
        return "/".join([self.landing_path.rstrip("/"), dataset, *parts])


def load_env(env: str | None = None) -> EnvConfig:
    env = env or os.environ.get("TRIPFLOW_ENV", "local")
    path = CONF_DIR / "environments" / f"{env}.yaml"
    if not path.exists():
        raise FileNotFoundError(f"no environment config {env!r} at {path}")
    raw = yaml.safe_load(path.read_text())
    storage = raw.get("storage", {})
    kafka = raw.get("kafka") or {}
    mlflow = raw.get("mlflow") or {}
    return EnvConfig(
        env=raw.get("env", env),
        landing_path=raw["landing_path"],
        storage_mode=storage.get("mode", PATH_MODE),
        lakehouse_path=storage.get("lakehouse_path"),
        catalog=storage.get("catalog"),
        checkpoints_path=raw.get("checkpoints_path"),
        kafka_bootstrap=os.environ.get("TRIPFLOW_KAFKA_BOOTSTRAP", kafka.get("bootstrap_servers")),
        kafka_options={k: str(v) for k, v in (kafka.get("options") or {}).items()},
        mlflow_tracking_uri=os.environ.get("MLFLOW_TRACKING_URI", mlflow.get("tracking_uri")),
        mlflow_registry_uri=os.environ.get("MLFLOW_REGISTRY_URI", mlflow.get("registry_uri")),
        mlflow_experiment_root=mlflow.get("experiment_root", "tripflow"),
        ml_tmp_path=mlflow.get("tmp_path"),
    )
