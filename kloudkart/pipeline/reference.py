# load_reference: validates and stages the reference tables (product catalogue and promotion calendar).
from __future__ import annotations  # annotations are not evaluated at import time

from pyspark.sql import DataFrame, SparkSession  # Spark types
from pyspark.sql import functions as F  # Spark column functions

from .. import contracts, dq, schemas  # file contracts, data-quality errors, schemas
from .. import transform as X  # promotion parsing
from ..runtime import RunContext  # the run context


# ================================================================ reference
def load_reference(spark: SparkSession, ctx: RunContext) -> tuple[DataFrame, DataFrame]:  # stages products and promotions
    """Validates and stages the product and promotion files, raising on bad windows, and returns both DataFrames."""
    s = ctx.s  # the settings object
    contracts.check_parquet_schema(s.products_file, schemas.PRODUCTS_ARROW)  # the catalogue file must match its contract
    contracts.check_csv_header(s.promotions_file, schemas.PROMOTIONS_CSV.fieldNames())  # so must the calendar header
    products = spark.read.schema(schemas.PRODUCTS).parquet(str(s.products_file))  # read the catalogue
    promos_raw = (spark.read.schema(schemas.PROMOTIONS_CSV).option("header", True)  # read the calendar CSV ...
                  .option("mode", "FAILFAST").csv(str(s.promotions_file)))  # ... failing on any malformed row
    promos = X.parse_promotions(promos_raw)  # parse the window timestamps
    bad = promos.filter(F.col("starts_at").isNull() | F.col("ends_at").isNull()  # rows with a missing start or end ...
                        | (F.col("ends_at") <= F.col("starts_at"))).count()  # ... or an empty window
    if bad:  # any such row stops the run
        raise dq.DataQualityFailure(f"{bad} promotion rows have unparseable or empty windows")  # say how many
    run = F.lit(ctx.run_id)  # this run's id as a column value
    ctx.stage(products.withColumn("ingest_run_id", run), s.table("products")).overwrite(F.lit(True))  # replace products
    ctx.stage(promos.withColumn("ingest_run_id", run), s.table("promotions")).overwrite(F.lit(True))  # replace promotions
    return products, promos  # the caller uses them later
