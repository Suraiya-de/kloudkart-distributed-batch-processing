# Deletes files under a table's folder that no snapshot references (what a killed write leaves behind).
import datetime as dt  # timestamps for the age cut-off


# The SQL procedure refuses ages under 24 h; the pipeline lock means no write is in flight, so shorter ages use the Action API.
def remove_orphans(spark, table: str, older_than: dt.datetime) -> int:  # returns the number of files removed
    """Deletes files no snapshot references that are older than the cut-off and returns how many were removed."""
    if older_than <= dt.datetime.now(dt.timezone.utc).replace(tzinfo=None) - dt.timedelta(hours=24):  # at least 24 h old: SQL is allowed
        # The SQL procedure call below deletes the orphans older than the cut-off and returns one row per deleted file.
        return spark.sql(f"""CALL lake.system.remove_orphan_files(
                table => '{table}',
                older_than => TIMESTAMP '{older_than:%Y-%m-%d %H:%M:%S}')""").count()  # number of removed files
    jvm = spark._jvm  # handle to the JVM behind Spark
    jtable = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table)  # the Iceberg table object
    millis = int(older_than.replace(tzinfo=dt.timezone.utc).timestamp() * 1000)  # cut-off as epoch milliseconds
    result = (jvm.org.apache.iceberg.spark.actions.SparkActions.get(spark._jsparkSession)  # Iceberg Action API entry point
              .deleteOrphanFiles(jtable).olderThan(millis).execute())  # same safety checks, minus the 24 h floor
    it, removed = result.orphanFileLocations().iterator(), 0  # iterator over deleted paths, and a counter
    while it.hasNext():  # one step per deleted file
        it.next()  # consumes the path
        removed += 1  # counts it
    return removed  # number of removed files
