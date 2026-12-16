# Loads the raw sources the checks work on: products, clickstream events and order lines (contracts enforced, not cleaned).
from pyspark.sql import functions as F  # column helpers

from kloudkart import contracts, schemas  # file contracts and explicit schemas
from kloudkart import transform as X  # the readers that apply the contracts


def load_sources(spark, s, ev_files, or_files):  # returns products, events and orders as DataFrames
    """Returns the products, events and orders DataFrames read from the raw files with their contracts applied."""
    products = spark.read.schema(schemas.PRODUCTS).parquet(str(s.products_file))  # product catalogue
    by_c = {c.key: c for cs in schemas.CONTRACTS.values() for c in cs}  # contracts by key
    ev = None  # events, built up from the two platforms
    for key in ("clickstream/legacy", "clickstream/platform"):  # both clickstream contracts
        part = X.read_clickstream(spark, by_c[key], contracts.files_for(ev_files, key))  # reads that contract's files
        ev = part if ev is None else ev.unionByName(part)  # appends to the events so far
    orders = None  # orders, built up from the two platforms
    for key in ("orders/legacy", "orders/platform"):  # both order contracts
        part = X.read_orders(spark, by_c[key], contracts.files_for(or_files, key))  # reads that contract's files
        orders = part if orders is None else orders.unionByName(part)  # appends to the orders so far
    orders = orders.withColumn("export_date",  # adds the export date taken from the file name
                               F.regexp_extract("source_file", r"export_date=([\d-]+)", 1))  # pulls it out with a regex
    return products, ev, orders  # the three sources
