"""MLflow wiring: tracking server, experiments and the champion / challenger registry.

Locally this is the MLflow server in the Docker stack (runs in SQLite, artifacts proxied
by the server). On Databricks it is the workspace tracking server with models in Unity
Catalog. Only conf/environments/<env>.yaml differs.
"""

from __future__ import annotations

import os
import shutil
import uuid

from tripflow.config import EnvConfig
from tripflow.spark import get_logger

log = get_logger("tripflow.ml")

CHAMPION = "champion"
PROMOTE_POLICIES = ("auto", "always", "never")


def configure(env: EnvConfig, dataset: str, model: str) -> str:
    """Point MLflow at the environment's server and select the model's experiment."""
    import mlflow

    if env.mlflow_tracking_uri:
        mlflow.set_tracking_uri(env.mlflow_tracking_uri)
    if env.mlflow_registry_uri:
        mlflow.set_registry_uri(env.mlflow_registry_uri)
    name = env.experiment(dataset, model)
    mlflow.set_experiment(name)
    return name


def champion_version(name: str):
    """The registered version under the champion alias, or None."""
    from mlflow import MlflowClient
    from mlflow.exceptions import MlflowException

    try:
        return MlflowClient().get_model_version_by_alias(name, CHAMPION)
    except MlflowException:
        return None  # no such model yet, or no champion alias


def should_promote(policy: str, challenger_rmse: float, champion_rmse: float | None) -> bool:
    """auto: promote when there is no comparable champion or the challenger is better."""
    if policy not in PROMOTE_POLICIES:
        raise ValueError(f"promote policy must be one of {PROMOTE_POLICIES}")
    if policy == "always":
        return True
    if policy == "never":
        return False
    return champion_rmse is None or challenger_rmse < champion_rmse


def promote(name: str, version: str) -> None:
    from mlflow import MlflowClient

    MlflowClient().set_registered_model_alias(name, CHAMPION, version)
    log.info("%s version %s is now @%s", name, version, CHAMPION)


def tag_version(name: str, version: str, tags: dict[str, object]) -> None:
    from mlflow import MlflowClient

    client = MlflowClient()
    for key, value in tags.items():
        client.set_model_version_tag(name, version, key, str(value))


def load_spark_model(env: EnvConfig, uri: str):
    """Load a logged Spark ML model where every executor can read it.

    mlflow.spark.load_model downloads into the driver's local temp dir, which executors on
    other machines cannot see. Download into the shared staging path instead (a Docker
    volume locally, a Unity Catalog volume on Databricks), load, and clean up. Loading is
    eager, so the files are not needed afterwards.
    """
    import mlflow
    from pyspark.ml import PipelineModel

    if not env.ml_tmp_path:
        return mlflow.spark.load_model(uri)
    staging = os.path.join(env.ml_tmp_path.removeprefix("file:"), f"load-{uuid.uuid4().hex}")
    os.makedirs(staging)
    try:
        local = mlflow.artifacts.download_artifacts(artifact_uri=uri, dst_path=staging)
        return PipelineModel.load(os.path.join(local, "sparkml"))
    finally:
        shutil.rmtree(staging, ignore_errors=True)


def model_uri(name: str, version: str | None = None) -> str:
    return f"models:/{name}/{version}" if version else f"models:/{name}@{CHAMPION}"
