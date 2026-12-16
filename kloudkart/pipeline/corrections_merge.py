# The Finance-corrections MERGE: materialises the applied corrections and merges them into staging order_lines.
from __future__ import annotations  # annotations are not evaluated at import time

from pyspark.sql import DataFrame, SparkSession  # Spark types

from ..runtime import RunContext  # the run context


def merge_corrections(spark: SparkSession, ctx: RunContext, lines_t: str, to_apply: DataFrame) -> None:  # merge into lines_t
    """Merges the applied corrections into staged order_lines, resetting discount, net revenue and correction notes."""
    # Materialise the (small) list: MERGE needs a deterministic source, and
    # the classification read the very table being merged into.
    cols = ["order_id", "line_no", "correct_discount_ghs", "reason", "raised_on"]  # the columns the MERGE needs
    (spark.createDataFrame(to_apply.select(*cols).collect(), to_apply.select(*cols).schema)  # collect the small list
     .createOrReplaceTempView("kk_corrections_to_apply"))  # expose it as a temp view
    # The MERGE statement, written as joined one-line pieces:
    # for each matching (order_id, line_no) it replaces the discount, recomputes net revenue and records why,
    # when and in which run the line was corrected.
    spark.sql(  # run the MERGE on the staging branch of order_lines
        "\n"  # the string started with a newline
        f"        MERGE INTO {lines_t} t\n"  # target: the staged order_lines table
        "        USING kk_corrections_to_apply c\n"  # source: the materialised corrections
        "        ON t.order_id = c.order_id AND t.line_no = c.line_no\n"  # match on the line's key
        "        WHEN MATCHED THEN UPDATE SET\n"  # only matched lines change
        "          t.discount_ghs = c.correct_discount_ghs,\n"  # the corrected discount
        "          t.net_ghs = CAST(t.gross_ghs - c.correct_discount_ghs AS DECIMAL(14,2)),\n"  # net revenue recomputed
        "          t.correction_reason = c.reason,\n"  # why Finance corrected it
        "          t.correction_raised_on = c.raised_on,\n"  # when Finance raised it
        f"          t.corrected_in_run = '{ctx.run_id}'\n"  # which run applied it
        "    "  # the indent that preceded the closing triple quotes
    )  # end of the MERGE statement
