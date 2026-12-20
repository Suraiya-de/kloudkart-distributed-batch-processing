# Schema of the audit.dq_results table that stores every data-quality check outcome.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pyspark.sql import types as T  # Spark types

_DQ_SCHEMA = T.StructType([  # one row per check per run
    T.StructField("ingest_run_id", T.StringType(), False),  # run that executed the check
    T.StructField("check_name", T.StringType(), False),  # name of the check
    T.StructField("severity", T.StringType(), False),  # "error" stops the run, "warn" does not
    T.StructField("passed", T.BooleanType(), False),  # whether the check passed
    T.StructField("observed", T.DoubleType()),  # measured value
    T.StructField("threshold", T.DoubleType()),  # value it was compared with
    T.StructField("detail", T.StringType()),  # explanation text
    T.StructField("checked_at", T.TimestampType(), False),  # when the check ran (UTC, naive)
])  # end of the results schema
