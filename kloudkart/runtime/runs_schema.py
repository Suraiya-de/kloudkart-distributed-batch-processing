# The Spark schema of one audit.runs row, used when the run log writes its start and end rows.
from pyspark.sql import types as T  # Spark column types

_RUNS_SCHEMA = T.StructType([  # the columns of audit.runs, in table order
    T.StructField("ingest_run_id", T.StringType(), False),  # unique id of the run
    T.StructField("job", T.StringType(), False),  # which job ran (rebuild, reprocess_month, ...)
    T.StructField("args", T.StringType()),  # the job's arguments as JSON
    T.StructField("profile", T.StringType()),  # the Spark profile used
    T.StructField("started_at", T.TimestampType(), False),  # when the run started
    T.StructField("finished_at", T.TimestampType()),  # when it ended (empty on the running row)
    T.StructField("status", T.StringType(), False),  # running | succeeded | failed
    T.StructField("seconds", T.DoubleType()),  # elapsed seconds (empty on the running row)
    T.StructField("published_snapshots", T.StringType()),  # table -> snapshot id published, as JSON
    T.StructField("spark_app_id", T.StringType()),  # the Spark application id
    T.StructField("message", T.StringType()),  # error text when the run failed
])  # end of the schema
