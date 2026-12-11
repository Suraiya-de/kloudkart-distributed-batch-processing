"""Local Spark session for unit tests: small, UTC, same correctness settings as jobs."""

import sys

import pytest

sys.path.insert(0, "/home/jovyan/work")


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    from kloudkart.spark import CORRECTNESS

    b = SparkSession.builder.appName("kk-tests")
    for k, v in {**CORRECTNESS, "spark.master": "local[2]",
                 "spark.sql.shuffle.partitions": "4",
                 "spark.eventLog.enabled": "false",
                 "spark.ui.enabled": "false",
                 "spark.driver.memory": "1g"}.items():
        b = b.config(k, v)
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
