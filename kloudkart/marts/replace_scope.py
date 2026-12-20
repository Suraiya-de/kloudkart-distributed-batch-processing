# Replaces the scope's rows of a small, year-partitioned mart on the staging branch (full overwrite, or delete plus append).
from pyspark.sql import (  # DataFrame for type hints; F is Spark's built-in function library
    DataFrame,
)
from pyspark.sql import functions as F

from .. import transform as X  # cleaning rules package, used here for month_bounds
from ..runtime import (
    RunContext,  # run context: staging table names and the stage() writer
)


# overwrite(filter) only drops whole files, and a mart's yearly files hold twelve months, so a one-month replace is a DELETE
# (copy-on-write: the affected year file, ~1 MB, is rewritten without the month) followed by an append. Both commits land on
# staging and are published together.
def _replace_scope(ctx: RunContext, df: DataFrame, table: str, col: str,  # replaces one scope of a mart
                   scope: str | None) -> None:  # scope = month (yyyy-MM) or None for the whole table
    """Replaces a mart's rows for the scope on staging: full overwrite, or delete the month then append."""
    if scope is None:  # full rebuild
        ctx.stage(df, table).overwrite(F.lit(True))  # overwrite everything
        return  # nothing more to do
    start, end = X.month_bounds(scope)  # first instant of the month and of the next one
    lit = (lambda v: f"DATE'{v.date()}'") if col.endswith("_date") else (lambda v: f"TIMESTAMP'{v}'")  # SQL literal by column type
    df.sparkSession.sql(f"DELETE FROM {ctx.staging(table)} "  # delete the month's rows from the staging table ...
                        f"WHERE {col} >= {lit(start)} AND {col} < {lit(end)}")  # ... that fall inside the half-open interval
    ctx.stage(df, table).append()  # then append the freshly built rows
