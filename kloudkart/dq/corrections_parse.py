# Parses the raw text columns of Finance's corrections list into typed columns (bad values become NULL).
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pyspark.sql import DataFrame  # Spark DataFrame type
from pyspark.sql import functions as F  # Spark column functions


def parse_corrections(raw: DataFrame) -> DataFrame:  # typed view of the raw corrections
    """Returns the raw corrections with trimmed text and typed id, line, amount and date; bad values become NULL."""
    return raw.select(  # keep the six columns the classifier needs
        F.trim("order_id").alias("order_id"),  # order id without stray spaces
        F.expr("try_cast(trim(line_no) AS INT)").alias("line_no"),  # line number, NULL if unreadable
        F.expr("try_cast(trim(correct_discount_ghs) AS DECIMAL(12,2))").alias("correct_discount_ghs"),  # amount, NULL if bad
        F.trim("reason").alias("reason"),  # why Finance corrected it
        F.expr("try_to_date(trim(raised_on), 'yyyy-MM-dd')").alias("raised_on"),  # date raised, NULL if bad
        "file_row",  # position in the file, used for ordering
    )  # end of the select
