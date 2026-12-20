# Reads the raw clickstream like the build does, replicates it and marks the rows that fail validation.
from pyspark.sql import functions as F  # column functions

from kloudkart import contracts  # file discovery
from kloudkart import transform as X  # the build's own transform code
from kloudkart.pipeline import (  # pipeline helpers
    CONTRACT_BY_KEY,
    _files_in_arrival_window,
    _union,
)

from .replicate import replicate  # row multiplier


def load_events(spark, s, ns):  # returns the files, the checked frame, the scope condition and the valid rows
    """Reads and replicates the raw clickstream, then returns files, checked rows, scope condition and valid rows."""
    files = _files_in_arrival_window(contracts.discover(s.clickstream_dir, "clickstream"), ns.scope)  # files in the scope
    products = spark.table("lake.curated.products").drop("ingest_run_id")  # catalogue for the validation
    attrs = X.file_attributes(spark, [(f.path, f.partition) for f in files])  # per-file attributes
    raw = _union([X.read_clickstream(spark, CONTRACT_BY_KEY[k], contracts.files_for(files, k), attrs)  # explicit-schema read
                  for k in ("clickstream/legacy", "clickstream/platform")  # both export formats
                  if contracts.files_for(files, k)])  # skipping formats without files
    raw = replicate(raw, ns.replicas)  # N copies of every row
    checked = X.event_reject_reason(raw, products).withColumn(  # adds the reject reason column
        "period_month",  # the month each row belongs to
        F.coalesce(F.date_format("event_ts", "yyyy-MM"), F.substring("arrival_partition", 1, 7)))  # event month, else arrival month
    scope_cond = F.lit(True) if ns.scope is None else F.col("period_month") == ns.scope  # whole history or one month
    valid = checked.filter(scope_cond).filter("reject_reason IS NULL")  # rows that pass validation
    return files, checked, scope_cond, valid  # everything the later phases need
