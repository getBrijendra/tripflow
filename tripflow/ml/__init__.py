"""Machine learning on the lakehouse: demand forecasting with Spark MLlib, tracked in MLflow."""

import os

# MLflow records the git commit of each run when git is available; inside the Spark
# containers it is not, so keep GitPython from warning on every import.
os.environ.setdefault("GIT_PYTHON_REFRESH", "quiet")

MODEL = "demand_forecast"
