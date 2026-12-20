# M003: performance fixes from the stage evidence and layout experiments (ADR-002, ADR-004). Metadata only.
# Write distribution becomes hash-by-partition (WRITE ORDERED BY had silently set range, costing ~290 s of extra scans);
# events get no sort within files (+43 % write time for no pruning); order_lines keeps its local sort.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pyspark.sql import SparkSession  # Spark session type

from ..config import Settings  # settings type


def m003_hash_distribution(spark: SparkSession, s: Settings, run_id: str) -> dict:  # switches write distribution to hash
    """Switches events and order_lines to hash write distribution and returns the settings now in force."""
    ev, ol = s.table("events"), s.table("order_lines")  # the two big curated tables
    spark.sql(f"ALTER TABLE {ev} WRITE UNORDERED")  # events: no sort within files
    spark.sql(f"ALTER TABLE {ev} SET TBLPROPERTIES ('write.distribution-mode' = 'hash')")  # events: hash distribution
    spark.sql(f"ALTER TABLE {ol} WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY order_date, category")  # lines: hash + local sort
    out = {}  # what each table ended up with
    for t in (ev, ol):  # check both tables
        props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {t}").collect()}  # table properties as a dict
        out[t] = {"distribution": props.get("write.distribution-mode"),  # the distribution mode now in force
                  "sort_order": props.get("sort-order", "none")}  # the sort order now in force
    return out  # details for the migration log
