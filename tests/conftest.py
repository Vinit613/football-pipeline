"""Shared pytest fixtures.

* ``spark`` -- a session-scoped local SparkSession for transform unit tests.
* ``sample_events_df`` -- the fixture events loaded with the production schema.
* ``warehouse_available`` -- gates the e2e test so the pure unit tests still
  run anywhere (``pytest``) even when the Docker stack is not up.
"""
from __future__ import annotations

from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture(scope="session")
def spark():
    from common.spark import get_spark
    spark = get_spark("football-tests")
    yield spark
    spark.stop()


@pytest.fixture()
def sample_events_df(spark):
    """Fixture events loaded exactly as the transform job loads real data."""
    import pyspark.sql.functions as F
    from transform import schemas
    df = (
        spark.read.schema(schemas.EVENT)
        .option("multiLine", "true")
        .json(str(FIXTURES / "sample_events.json"))
    )
    # Stand in for the match_id the real job recovers from the object key.
    return df.withColumn("match_id", F.lit(9999))


def _warehouse_reachable() -> bool:
    try:
        from common import db
        db.read_sql("SELECT 1 AS ok")
        return True
    except Exception:
        return False


@pytest.fixture(scope="session")
def warehouse_available():
    if not _warehouse_reachable():
        pytest.skip("warehouse not reachable (run inside the Docker stack for e2e)")
    return True
