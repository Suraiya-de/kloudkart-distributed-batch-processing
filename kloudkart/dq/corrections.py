# Gives every row of Finance's corrections list exactly one outcome (F-09).
# Outcomes: invalid, duplicate_in_file, conflicting_amounts, no_matching_order_line, applied.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pyspark.sql import DataFrame, Window  # DataFrame type and window specs
from pyspark.sql import functions as F  # Spark column functions

from .corrections_parse import parse_corrections  # typed columns


def classify_corrections(raw: DataFrame, lines: DataFrame) -> DataFrame:  # one outcome per correction row
    """Returns Finance's corrections with one outcome each: invalid, duplicate, conflicting, no match or applied."""
    # invalid: order id, line or amount cannot be read, or the amount is negative or larger than the line itself.
    # duplicate_in_file: an identical row appears earlier in the file.
    # conflicting_amounts: the same line is listed with different amounts; nothing is applied until Finance says which.
    # no_matching_order_line: the line does not exist in any export.   applied: merged into order_lines.
    p = parse_corrections(raw)  # typed columns
    unreadable = (F.col("order_id").isNull() | F.col("line_no").isNull()  # missing id or line
                  | F.col("correct_discount_ghs").isNull() | F.col("raised_on").isNull())  # missing amount or date
    w_same = Window.partitionBy("order_id", "line_no", "correct_discount_ghs",  # rows identical in every field
                                "reason", "raised_on").orderBy("file_row")  # numbered in file order
    p = p.withColumn("_dup", F.row_number().over(w_same) > 1)  # true for every repeat after the first
    w_key = Window.partitionBy("order_id", "line_no")  # all rows about one order line
    p = p.withColumn("_amounts", F.size(F.collect_set(  # how many distinct amounts the line has
        F.when(~F.col("_dup"), F.col("correct_discount_ghs"))).over(w_key)))  # ignoring repeated rows
    j = p.join(lines, ["order_id", "line_no"], "left")  # attach the order line, if it exists
    outcome = (  # first matching rule wins
        F.when(unreadable, "invalid")  # cannot be read
        .when(F.col("_dup"), "duplicate_in_file")  # repeat of an earlier row
        .when(F.col("_amounts") > 1, "conflicting_amounts")  # several amounts for one line
        .when(F.col("gross_ghs").isNull(), "no_matching_order_line")  # the line does not exist
        .when((F.col("correct_discount_ghs") < 0)  # negative amount
              | (F.col("correct_discount_ghs") > F.col("gross_ghs")), "invalid")  # or more than the line itself
        .otherwise("applied"))  # everything else is applied
    return j.withColumn("outcome", outcome).drop("_dup", "_amounts")  # add the outcome, drop helper columns
