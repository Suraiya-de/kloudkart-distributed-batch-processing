# Local Spark session for unit tests: small, UTC, same correctness settings as the jobs.

import sys  # standard library: used to extend the import path
from pathlib import Path  # locates the project folder from this file

import pytest  # test framework that provides the fixture decorator

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the project folder, so the packages import from anywhere


@pytest.fixture(scope="session")  # one Spark session is shared by every test in the run
def spark():  # builds, yields and finally stops the shared local Spark session
    """Provides one small local Spark session for the whole test run and stops it afterwards."""
    from pyspark.sql import (
        SparkSession,  # imported lazily so plain-Python tests do not need Spark at import time
    )

    from kloudkart.spark import (
        CORRECTNESS,  # the same correctness settings the real jobs use
    )

    b = SparkSession.builder.appName("kk-tests")  # starts a session builder with a recognisable app name
    for k, v in {**CORRECTNESS, "spark.master": "local[2]",  # job settings plus a local two-core master
                 "spark.sql.shuffle.partitions": "4",  # few shuffle partitions because the test data is tiny
                 "spark.eventLog.enabled": "false",  # no event log needed for unit tests
                 "spark.ui.enabled": "false",  # no web UI needed for unit tests
                 "spark.driver.memory": "1g"}.items():  # small driver heap, then iterate over all settings
        b = b.config(k, v)  # applies one setting to the builder
    s = b.getOrCreate()  # creates the session (or reuses an existing one)
    s.sparkContext.setLogLevel("ERROR")  # keeps the test output quiet
    yield s  # hands the session to the tests
    s.stop()  # shuts Spark down after the last test
