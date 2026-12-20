# Helpers shared by migrations: create the migration log table, and fast-forward main to the staging branch.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pyspark.sql import SparkSession  # Spark session type

from ..config import STAGING_BRANCH, Settings  # staging branch name and settings type


def _ensure_log(spark: SparkSession, s: Settings) -> str:  # creates the log table if needed and returns its name
    """Creates the schema_migrations log table if missing and returns its full name."""
    t = f"{s.audit_ns}.schema_migrations"  # fully qualified log table name
    # SQL that creates the migration log table (id, description, applied_at, run_id, details) in Iceberg.
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {t} (
        id STRING NOT NULL, description STRING, applied_at TIMESTAMP NOT NULL,
        run_id STRING, details STRING) USING iceberg
        COMMENT 'Migrations applied to this environment, in order.'""")  # runs only when the table is missing
    return t  # name of the log table


def _publish(spark: SparkSession, table: str) -> int:  # makes main point at the staging branch; returns the snapshot id
    """Fast-forwards main to the staging branch of a table and returns main's new snapshot id."""
    spark.sql(f"CALL lake.system.fast_forward('{table}', 'main', '{STAGING_BRANCH}')")  # publish staging as main
    return spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()[0]  # main's snapshot id
