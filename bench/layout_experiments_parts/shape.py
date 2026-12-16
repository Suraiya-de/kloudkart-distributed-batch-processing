# Size and file count of a variant table, read from its Iceberg `files` metadata table.
def table_shape(spark, t: str) -> dict:  # number of data files, total bytes and average file size in MB
    """Reads an Iceberg table's files metadata; returns its data file count, total bytes and average file MB."""
    r = spark.sql(f"SELECT count(*) n, sum(file_size_in_bytes) b, avg(file_size_in_bytes) a "  # aggregate over the files table
                  f"FROM {t}.files").first()  # one result row
    return {"data_files": r["n"], "bytes": int(r["b"] or 0), "avg_file_mb": round((r["a"] or 0) / 1e6, 1)}  # tidy figures
