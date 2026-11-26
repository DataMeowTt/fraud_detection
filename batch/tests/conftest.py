"""Local Spark + Iceberg (Hadoop catalog in a temp dir). Needs Java 17 and the iceberg-spark-runtime jar:
    SPARK_JARS=/path/iceberg-spark-runtime-3.5_2.12-1.9.2.jar pytest
"""
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    if not os.getenv("SPARK_JARS"):
        pytest.skip("SPARK_JARS (iceberg-spark-runtime jar) not set")
    os.environ.update({
        "ICEBERG_CATALOG": "hadoop",
        "WAREHOUSE": str(tmp_path_factory.mktemp("warehouse")),
        "SPARK_SHUFFLE_PARTITIONS": "4",
    })
    from fraud_batch.common import spark_session
    session = spark_session("tests")
    yield session
    session.stop()
