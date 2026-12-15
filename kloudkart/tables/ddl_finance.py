# Iceberg DDL pieces for the finance_corrections and quarantine tables.
# Each function returns exact CREATE TABLE text, byte-for-byte what the old tables.py built.
from __future__ import annotations  # annotations are not evaluated at import time

from ..config import Settings  # the settings object that knows the table names
from .props import _props  # shared TBLPROPERTIES text, used inside the f-string pieces below

def finance_corrections_sql(s: Settings) -> str:  # builds the CREATE TABLE statement for finance_corrections
    return (  # one SQL string made of the pieces below, byte-for-byte the original text
        "\n"  # starts the statement with a newline, like the original triple-quoted string
        f"        CREATE TABLE IF NOT EXISTS {s.table('finance_corrections')} (\n"  # opens CREATE TABLE for finance_corrections
        "          order_id             STRING,\n"  # column order_id (STRING)
        "          line_no              INT,\n"  # column line_no (INT)
        "          correct_discount_ghs DECIMAL(12,2),\n"  # column correct_discount_ghs (DECIMAL(12,2))
        "          reason               STRING,\n"  # column reason (STRING)
        "          raised_on            DATE,\n"  # column raised_on (DATE)
        "          file_row             INT     NOT NULL COMMENT 'Line number in finance_corrections.csv "  # SQL line continues below
        "(header = 1)',\n"  # column file_row (INT, required)
        "          outcome              STRING  NOT NULL COMMENT 'applied | duplicate_in_file | "  # SQL line continues below
        "no_matching_order_line | conflicting_amounts | invalid',\n"  # column outcome (STRING, required)
        "          discount_before      DECIMAL(12,2)    COMMENT 'Discount on the line before this "  # SQL line continues below
        "correction',\n"  # column discount_before (DECIMAL(12,2))
        "          ingest_run_id        STRING  NOT NULL\n"  # column ingest_run_id (STRING, required)
        "        ) USING iceberg\n"  # closes the column list and stores the table as Iceberg
        f"        TBLPROPERTIES ({_props()})\n"  # opens the table properties list
        "        COMMENT 'Every row of Finance''s correction list and what became of it.'\n"  # table description stored with the table
        "        "  # closes the original triple-quoted string (its last indent)
    )  # end of the joined pieces

def quarantine_sql(s: Settings) -> str:  # builds the CREATE TABLE statement for quarantine
    return (  # one SQL string made of the pieces below, byte-for-byte the original text
        "\n"  # starts the statement with a newline, like the original triple-quoted string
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
        "        "  # closes the original triple-quoted string (its last indent)
    )  # end of the joined pieces
