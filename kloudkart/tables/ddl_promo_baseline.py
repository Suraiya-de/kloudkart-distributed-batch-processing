# Iceberg DDL pieces for the promo_baseline_days table.
# Each function returns the exact CREATE TABLE text.
from __future__ import annotations  # annotations are not evaluated at import time

from ..config import Settings  # the settings object that knows the table names
from .props import (
    _props,  # shared TBLPROPERTIES text, used inside the f-string pieces below
)


def promo_baseline_days_sql(s: Settings) -> str:  # builds the CREATE TABLE statement for promo_baseline_days
    """Returns the CREATE TABLE text for the table of ordinary days each promotion was compared with."""
    return (  # one SQL string made of the pieces below
        "\n"  # starts the statement with a newline
        f"        CREATE TABLE IF NOT EXISTS {s.table('promo_baseline_days')} (\n"  # opens CREATE TABLE for promo_baseline_days
        "          promo_code    STRING NOT NULL,\n"  # column promo_code (STRING, required)
        "          baseline_date DATE   NOT NULL,\n"  # column baseline_date (DATE, required)
        "          ingest_run_id STRING NOT NULL\n"  # column ingest_run_id (STRING, required)
        "        ) USING iceberg\n"  # closes the column list and stores the table as Iceberg
        f"        TBLPROPERTIES ({_props()})\n"  # opens the table properties list
        "        COMMENT 'Which ordinary days each promotion was compared with (so the lift can be checked "  # SQL line continues below
        "by hand).'\n"  # table description stored with the table
        "        "  # the indent that ends the statement text
    )  # end of the joined pieces
