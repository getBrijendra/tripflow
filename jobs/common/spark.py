"""SparkSession and logging helpers.

Cluster settings (Delta, S3A, event logs) live in spark-defaults.conf locally and in the
cluster config on Databricks, so jobs stay free of environment-specific settings.
"""

from __future__ import annotations

import logging
import sys

from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    return SparkSession.builder.appName(app_name).getOrCreate()


def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s - %(message)s"))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger
