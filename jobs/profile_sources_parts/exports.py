# Checks order re-exports: lines per export, line copies, status transitions between copies, pending share by day of month.
from pyspark.sql import Window  # window specification for per-line copies
from pyspark.sql import functions as F  # column helpers

from .results import record, rows  # result store


def order_exports(orders) -> None:  # records re-export and pending-status findings
    """Records re-export findings: export sizes, line copies, status changes between copies and pending share by day."""
    record("order_lines_per_export", rows(  # size and pending share of each export
        orders.groupBy("export_date", "source_system").agg(  # per export date and platform
            F.count("*").alias("lines"),  # lines in the export
            F.min("order_ts_recorded").alias("first_order"),  # earliest order in it
            F.max("order_ts_recorded").alias("last_order"),  # latest order in it
            F.round(F.avg((F.col("status") == "pending").cast("int")), 4).alias("pending_share"))  # share still pending
        .orderBy("export_date"), 40))  # chronological, at most 40 exports
    wk = Window.partitionBy("order_id", "line_no")  # all copies of one order line
    od2 = (orders.withColumn("copies", F.count(F.lit(1)).over(wk))  # copies per line
                 .withColumn("fin", F.xxhash64("quantity", "unit_price_ghs", "discount_ghs",  # hash of the money columns
                                               "product_id", "order_ts_recorded", "channel"))  # and identifying columns
                 .withColumn("fin_variants", F.size(F.collect_set("fin").over(wk)))  # distinct money variants per line
                 .withColumn("status_variants", F.size(F.collect_set("status").over(wk))))  # distinct statuses per line
    record("order_line_copies", rows(  # copies by how much they differ
        od2.groupBy("copies", "fin_variants", "status_variants").agg(  # per copy count and variant counts
            F.count("*").alias("rows"))))  # rows in each case
    trans = (od2.filter("copies = 2")  # lines exported twice
             .groupBy("order_id", "line_no")  # one row per line
             .agg(F.max_by("status", "exported_at").alias("latest"),  # status in the latest export
                  F.min_by("status", "exported_at").alias("first")))  # status in the first export
    record("reexport_status_transitions", rows(  # how statuses change between exports
        trans.groupBy("first", "latest").count().orderBy("first", "latest")))  # counts per transition
    first_exp = orders.filter("export_date != '2026-01-05'")  # drops the one-off first export
    record("pending_share_by_day_of_month", rows(  # pending share by day of month
        first_exp.groupBy(F.dayofmonth(F.date_add(F.last_day("order_ts_recorded"), 0))  # length of the month
                          .alias("month_len"),  # named month_len
                          F.dayofmonth("order_ts_recorded").alias("dom"))  # day of month of the order
        .agg(F.round(F.avg((F.col("status") == "pending").cast("int")), 3).alias("pending"))  # share pending
        .filter("pending > 0").orderBy("month_len", "dom")))  # only days with pending lines, ordered
