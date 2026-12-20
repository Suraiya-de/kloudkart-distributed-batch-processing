# Order-line de-duplication (latest export wins, F-08) and the final curated column selection with Finance's correction columns.
from pyspark.sql import (  # DataFrame hint, Window for per-line grouping, F for built-ins
    DataFrame,
    Window,
)
from pyspark.sql import functions as F


# One row per (order_id, line_no): the most recent export wins (F-08). November 2025 was exported twice and the second export
# carries final statuses for lines the first still showed as pending; keeping both would double-count Black Friday 2025.
def dedupe_order_lines(df: DataFrame) -> DataFrame:  # keeps the newest export of every order line
    """Keeps only the newest export of each (order_id, line_no) and counts how many exports held it."""
    w = Window.partitionBy("order_id", "line_no")  # all copies of one order line
    w_ord = w.orderBy(F.col("exported_at").desc(), F.col("source_file").desc())  # newest export first, ties by file name
    return (df  # start of the transformation chain
            .withColumn("export_copies", F.count(F.lit(1)).over(w).cast("int"))  # how many exports contained the line
            .withColumn("_rn", F.row_number().over(w_ord))  # 1 for the newest copy
            .filter(F.col("_rn") == 1)  # keep only the newest copy
            .drop("_rn"))  # remove the helper column


def finalise_order_lines(df: DataFrame, run_id: str) -> DataFrame:  # selects the curated column order and money columns
    """Selects curated order-line columns in table order, computing gross and net money and empty correction columns."""
    gross = (F.col("quantity") * F.col("unit_price_ghs")).cast("decimal(14,2)")  # line value before discount
    return df.select(  # explicit column list fixes the order
        "order_id", "line_no", "order_ts", F.to_date("order_ts").alias("order_date"),  # key, corrected time, derived date
        "order_ts_recorded", "ts_correction_seconds", "customer_id", "product_id",  # audit time, correction, customer, product
        "category", "quantity", "unit_price_ghs",  # category, quantity, unit price
        gross.alias("gross_ghs"),  # line value before discount
        F.col("discount_ghs"),  # current discount (Finance may correct it later)
        F.col("discount_ghs").alias("discount_ghs_exported"),  # the discount exactly as exported
        (gross - F.col("discount_ghs")).cast("decimal(14,2)").alias("net_ghs"),  # value after discount
        "promo_code", "channel", "city", "status",  # sales context
        (F.col("status") != "pending").alias("status_is_final"),  # pending lines may still change
        "exported_at", "export_copies", "source_system", "source_file",  # export and lineage columns
        F.lit(run_id).alias("ingest_run_id"),  # the run that wrote the row
        # M002 (Finance: every corrected line says why). NULL here; the corrections MERGE fills them for the lines it corrects.
        F.lit(None).cast("string").alias("correction_reason"),  # why the line was corrected
        F.lit(None).cast("date").alias("correction_raised_on"),  # when the correction was raised
        F.lit(None).cast("string").alias("corrected_in_run"),  # which run applied the correction
    )  # end of the select
