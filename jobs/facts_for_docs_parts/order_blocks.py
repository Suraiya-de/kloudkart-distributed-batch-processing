# Summary tables computed from the order_lines table: lines per channel/correction and status mix.
from pyspark.sql import functions as F  # aggregate helpers

from .block import block  # formats a DataFrame as a pipe table


def add_order_blocks(out: list[str], lines) -> None:  # appends the order_lines tables to the output list
    """Appends two tables to out from order lines: lines per channel and clock correction, and the status mix."""
    out.append(block(lines.groupBy("channel", "ts_correction_seconds").agg(  # lines per channel and clock correction
        F.count("*").alias("lines"), F.countDistinct("order_id").alias("orders"),  # line and order counts
        F.min("order_ts").alias("first"), F.max("order_ts").alias("last"))  # first and last order time
        .orderBy("channel", "ts_correction_seconds")))  # stable ordering

    out.append(block(lines.groupBy("status").agg(  # lines and net revenue per order status
        F.count("*").alias("n"), F.round(F.sum("net_ghs"), 0).alias("net")).orderBy("status")))  # counts and rounded net sum
