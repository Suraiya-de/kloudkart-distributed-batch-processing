# Formats a Spark DataFrame as a plain pipe table for the facts text file.
from pyspark.sql import DataFrame  # type of the table being formatted


def block(df: DataFrame, n: int = 50) -> str:  # A DataFrame as a pipe table, without Spark's +---+ border lines
    """Returns a DataFrame as a plain pipe-separated text table (first n rows), without Spark border lines."""
    text = df._jdf.showString(n, 0, False)  # Spark's own show() output as a string, no truncation
    return "\n".join(line for line in text.splitlines() if not line.startswith("+"))  # drops the +---+ border lines
