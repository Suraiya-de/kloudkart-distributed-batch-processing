# ensure_tables: creates every table (idempotent) and gives each new empty table a first snapshot.
from __future__ import annotations  # annotations are not evaluated at import time

from pyspark.sql import (
    SparkSession,  # the Spark session type used for SQL and catalog calls
)

from ..config import Settings  # the settings object that knows the table names
from .ddl import ddl  # builds the list of CREATE statements
from .lists import PUBLISHED_TABLES  # the tables that need a first snapshot


def ensure_tables(spark: SparkSession, s: Settings) -> None:  # creates all tables and their first snapshots
    """Creates every table if missing and commits an empty first snapshot to published tables that have none."""
    for stmt in ddl(s):  # run every CREATE/ALTER statement in order
        spark.sql(stmt)  # idempotent: IF NOT EXISTS makes a second run a no-op
    # A branch can only be created on a table that has a snapshot, so give
    # every new, empty table one (an empty append is a valid Iceberg commit).
    for name in PUBLISHED_TABLES:  # visit every published table
        t = s.table(name)  # full identifier of the table
        if not spark.catalog.tableExists(t):  # some tables are made by migrations, not by the DDL
            continue        # created by a migration (kloudkart/migrations.py)
        if spark.sql(f"SELECT count(*) FROM {t}.snapshots").first()[0] == 0:  # true when the table has no snapshot yet
            spark.table(t).limit(0).writeTo(t).append()  # commit an empty append to create the first snapshot
