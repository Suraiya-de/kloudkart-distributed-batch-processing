# Builds the small per-file lookup table (URI, relative path, arrival folder, arrival order) that rows are joined to.
from pyspark.sql import (  # DataFrame for the return type, SparkSession to create the lookup frame
    DataFrame,
    SparkSession,
)

from .paths import (
    relative_path,  # Python twin used to compute each file's path relative to the export root
)


# One row per raw file: its URI as Spark reports it, its relative path, arrival folder and arrival-order number. It is joined
# (broadcast) to every row on `_metadata.file_path`, a hash lookup instead of four regexes over a 70-character path
# (measured: runtime_report.md, T-3). file_seq numbers files in arrival order (folder, then file name), which dedupe relies on.
def file_attributes(spark: SparkSession, paths: list[tuple[str, str]]) -> DataFrame:  # lineage lookup frame, one row per raw file
    """Builds a small lookup of each raw file's URI, relative path, arrival folder and arrival order number."""
    rows = sorted((part, relative_path(p), p) for p, part in paths)  # order by arrival folder, then relative path
    return spark.createDataFrame(  # builds the frame from plain Python tuples with an explicit schema
        [("file:" + p if not p.startswith("file:") else p, rel, part, i)  # URI with the file: prefix, relative path, folder, seq
         for i, (part, rel, p) in enumerate(rows)],  # number the files 0, 1, 2 ... in sorted order
        "_file_uri string, source_file string, arrival_partition string, file_seq int")  # schema of the lookup frame
