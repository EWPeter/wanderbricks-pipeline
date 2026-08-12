# tests/conftest.py

import pytest
from src.utils.spark_session import get_spark

@pytest.fixture(scope="session")
def spark():
    """
    Session-scoped SparkSession fixture.
    Creates one connection for the entire test run (fast).
    """
    return get_spark()