# Measures one Iceberg table (data files, sizes, snapshots, manifests, files and bytes on disk) before/after each step.
from pyspark.sql import functions as F  # aggregate helpers for the files metadata table


def table_stats(spark, t: str) -> dict:  # returns a dict of size and count figures for table t
    """Returns a dict of file counts, sizes, snapshot and manifest counts, and real disk use for one Iceberg table."""
    f = spark.table(f"{t}.files").agg(  # aggregates over the table's current data files
        F.count("*").alias("data_files"),  # number of data files
        F.coalesce(F.sum("file_size_in_bytes"), F.lit(0)).alias("bytes"),  # total bytes, 0 for an empty table
        F.coalesce(F.avg("file_size_in_bytes"), F.lit(0)).alias("avg_file_bytes"),  # average file size, 0 when empty
        F.coalesce(F.sum((F.col("file_size_in_bytes") < 16 * 1024 * 1024).cast("int")),  # counts files under 16 MiB
                   F.lit(0)).alias("files_under_16mb")).first().asDict()  # 0 when empty; first row as a dict
    f["snapshots"] = spark.table(f"{t}.snapshots").count()  # number of snapshots kept
    f["manifests"] = spark.table(f"{t}.manifests").count()  # number of manifest files
    loc = spark.sql(f"DESCRIBE TABLE EXTENDED {t}").filter("col_name = 'Location'").first()[1]  # the table's storage folder
    jvm = spark.sparkContext._jvm  # handle to the JVM behind Spark, to reach Hadoop file APIs
    path = jvm.org.apache.hadoop.fs.Path(loc)  # the table folder as a Hadoop path
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())  # the file system holding it
    summary = fs.getContentSummary(path)  # counts everything under the folder, referenced or not
    f["files_on_disk"] = summary.getFileCount()  # real number of files on disk
    f["bytes_on_disk"] = summary.getLength()  # real number of bytes on disk
    return {k: (round(v) if isinstance(v, float) else v) for k, v in f.items()}  # rounds floats to whole numbers
