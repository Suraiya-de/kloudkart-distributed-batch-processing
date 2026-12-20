# Records every raw file the run discovered (path, contract, rows, size, partition) in the audit.source_files table.
# Nana's rule: every raw row is accounted for, from the exports to the curated tables.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pyspark.sql import SparkSession  # Spark session type

from ..contracts import SourceFile  # validated file record
from ..runtime import RunContext  # run bookkeeping (run id, table names)


# ============================================================ source ledger
def record_source_files(spark: SparkSession, ctx: RunContext, files: list[SourceFile]) -> None:  # appends one row per raw file
    """Appends one row per discovered raw file (path, contract, rows, size, partition, run id) to source_files."""
    rows = [(f.path, f.source, f.contract, f.num_rows, f.size_bytes, f.partition, ctx.run_id)  # one tuple per file
            for f in files]  # over every discovered file
    schema = ("path string, source string, contract string, num_rows bigint, "  # column list, part 1
              "size_bytes bigint, partition string, ingest_run_id string")  # column list, part 2
    spark.createDataFrame(rows, schema).writeTo(ctx.s.table("source_files")).append()  # append to the audit table
