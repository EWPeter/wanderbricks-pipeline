# src/utils/spark_session.py

import os

from pyspark.sql import SparkSession


def get_spark():
    """
    Returns a SparkSession that works both locally
    (via Databricks Connect) and on a Databricks cluster
    (as a Lakeflow Job task).

    - Locally: reads DATABRICKS_HOST / DATABRICKS_TOKEN from env vars.
    - On-cluster: auto-detects the runtime and connects directly.
    """
    if os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        return SparkSession.builder.getOrCreate()

    from databricks.connect import DatabricksSession

    return DatabricksSession.builder.serverless().getOrCreate()