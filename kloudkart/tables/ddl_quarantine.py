# Iceberg DDL for the quarantine table: raw rows that could not be curated, kept with the reason.
# The function returns the exact CREATE TABLE text.
from __future__ import annotations  # annotations are not evaluated at import time

from ..config import Settings  # the settings object that knows the table names
from .props import (
    _props,  # shared TBLPROPERTIES text, used inside the f-string pieces below
)


def quarantine_sql(s: Settings) -> str:  # builds the CREATE TABLE statement for quarantine
    """Returns the CREATE TABLE text for the quarantine table of raw rows rejected with a reason."""
    return (  # one SQL string made of the pieces below
        "\n"  # starts the statement with a newline
        f"        CREATE TABLE IF NOT EXISTS {s.table('quarantine')} (\n"  # opens CREATE TABLE for quarantine
        "          source        STRING NOT NULL COMMENT 'clickstream | orders | promotions | "  # SQL line continues below
        "corrections',\n"  # column source (STRING, required)
        "          reason        STRING NOT NULL,\n"  # column reason (STRING, required)
        "          period_month  STRING          COMMENT 'yyyy-MM the row belongs to, when known',\n"  # column period_month (STRING)
        "          record_json   STRING NOT NULL COMMENT 'The raw row, as JSON',\n"  # column record_json (STRING, required)
        "          source_file   STRING,\n"  # column source_file (STRING)
        "          ingest_run_id STRING NOT NULL\n"  # column ingest_run_id (STRING, required)
        "        ) USING iceberg\n"  # closes the column list and stores the table as Iceberg
        "        PARTITIONED BY (source, period_month)\n"  # partitions the table by source, period_month
        f"        TBLPROPERTIES ({_props()})\n"  # opens the table properties list
        "        COMMENT 'Raw rows that could not be curated, with the reason. Part of the "  # SQL line continues below
        "reconciliation.'\n"  # table description stored with the table
        "        "  # the indent that ends the statement text
    )  # end of the joined pieces
