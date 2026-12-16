# Iceberg DDL pieces for the audit.dq_results and audit.runs tables.
# Each function returns the exact CREATE TABLE text.
from __future__ import annotations  # annotations are not evaluated at import time

from ..config import Settings  # the settings object that knows the table names


def dq_results_sql(s: Settings) -> str:  # builds the CREATE TABLE statement for dq_results
    """Returns the CREATE TABLE text for the audit table holding data-quality check results."""
    return (  # one SQL string made of the pieces below
        "\n"  # starts the statement with a newline
        f"        CREATE TABLE IF NOT EXISTS {s.table('dq_results')} (\n"  # opens CREATE TABLE for dq_results
        "          ingest_run_id STRING NOT NULL, check_name STRING NOT NULL, severity STRING NOT "  # SQL line continues below
        "NULL,\n"  # columns ingest_run_id, check_name, severity
        "          passed BOOLEAN NOT NULL, observed DOUBLE, threshold DOUBLE, detail "  # SQL line continues below
        "STRING,\n"  # columns passed, observed, threshold, detail
        "          checked_at TIMESTAMP NOT NULL\n"  # column checked_at (TIMESTAMP, required)
        "        ) USING iceberg TBLPROPERTIES ('format-version' = "  # SQL line continues below
        "'2')\n"  # closes the column list and stores the table as Iceberg and sets table properties
        "        COMMENT 'Data-quality gate results. A failed error-severity check blocks "  # SQL line continues below
        "publication.'\n"  # table description stored with the table
        "        "  # the indent that ends the statement text
    )  # end of the joined pieces


def runs_sql(s: Settings) -> str:  # builds the CREATE TABLE statement for runs
    """Returns the CREATE TABLE text for the audit table that logs each run's start and end."""
    return (  # one SQL string made of the pieces below
        "\n"  # starts the statement with a newline
        f"        CREATE TABLE IF NOT EXISTS {s.table('runs')} (\n"  # opens CREATE TABLE for runs
        "          ingest_run_id STRING NOT NULL, job STRING NOT NULL, args STRING, profile "  # SQL line continues below
        "STRING,\n"  # columns ingest_run_id, job, args, profile
        "          started_at TIMESTAMP NOT NULL, finished_at TIMESTAMP, status STRING NOT "  # SQL line continues below
        "NULL,\n"  # columns started_at, finished_at, status
        "          seconds DOUBLE, published_snapshots STRING, spark_app_id STRING, message "  # SQL line continues below
        "STRING\n"  # columns seconds, published_snapshots, spark_app_id, message
        "        ) USING iceberg TBLPROPERTIES ('format-version' = "  # SQL line continues below
        "'2')\n"  # closes the column list and stores the table as Iceberg and sets table properties
        "        COMMENT 'One row per run start and one per run end (status running | succeeded | "  # SQL line continues below
        "failed).'\n"  # table description stored with the table
        "        "  # the indent that ends the statement text
    )  # end of the joined pieces
