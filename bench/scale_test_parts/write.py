# The throw-away write: creates the scale table, writes the deduplicated events into it and counts them.
import time  # times the write

from kloudkart import transform as X  # the build's own transform code
from kloudkart.pipeline import _scope_filter  # overwrite filter for the scope
from kloudkart.tables import COMMON_PROPS  # production table properties

from .settings import TABLE  # name of the throw-away table


def write_events(spark, ns, valid, dups):  # returns (rows written, write seconds)
    """Writes deduplicated events into a fresh throw-away Iceberg table; returns rows written and seconds."""
    props = {k: v for k, v in COMMON_PROPS.items() if k != "write.wap.enabled"}  # production properties minus WAP
    plist = ", ".join(f"'{k}'='{v}'" for k, v in props.items())  # the properties as SQL 'k'='v' pairs
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bench")  # namespace for benchmark tables
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")  # remove leftovers of an earlier run
    # CREATE TABLE statement built from three single-line pieces.
    spark.sql(f"CREATE TABLE {TABLE} USING iceberg PARTITIONED BY (months(event_ts))\n"  # table name, format and partitioning
              f"                  TBLPROPERTIES ({plist})\n"  # production table properties
              "                  AS SELECT * FROM lake.curated.events WHERE false")  # empty table with the events schema
    t_write = time.time()  # start of the write
    good = X.finalise_events(X.dedupe_events_keyed(valid, dups), "scale-test")  # dedupe by the scanned keys and finish the rows
    good.writeTo(TABLE).overwrite(_scope_filter("event_ts", ns.scope))  # write into the throw-away table
    write_s = time.time() - t_write  # seconds the write took
    written = spark.table(TABLE).count()  # rows now in the table
    return written, write_s  # results for the record
