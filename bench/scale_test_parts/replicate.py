# Multiplies the raw rows N times without storing them, making the copies distinct by suffixing their ids.
from pyspark.sql import functions as F  # column functions


def replicate(raw, n: int):  # every row n times; copies > 0 get '#<copy>' on their ids
    """Returns the data frame with every row repeated n times, adding '#copy' to ids of copies after the first."""
    if n == 1:  # nothing to multiply
        return raw  # the data is used as it is
    spark = raw.sparkSession  # session that owns the data frame
    copies = F.broadcast(spark.range(n).withColumnRenamed("id", "_copy"))  # tiny table 0..n-1, broadcast to every task
    j = raw.crossJoin(copies)  # pairs every row with every copy number
    sfx = F.when(F.col("_copy") > 0, F.concat(F.lit("#"), F.col("_copy").cast("string")))  # '#<copy>' for copies, NULL for copy 0
    for c in ("event_id", "session_id", "order_id"):  # the id columns that must stay unique per copy
        j = j.withColumn(c, F.when(F.col(c).isNull(), None)  # keep NULL ids as NULL
                         .otherwise(F.concat_ws("", F.col(c), sfx)))  # append the suffix (nothing for copy 0)
    return j.drop("_copy")  # the helper column is no longer needed
