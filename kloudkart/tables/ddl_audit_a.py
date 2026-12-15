# Iceberg DDL pieces for the audit.source_files and audit.reconciliation tables.
# Each function returns exact CREATE TABLE text, byte-for-byte what the old tables.py built.
from __future__ import annotations  # annotations are not evaluated at import time

from ..config import Settings  # the settings object that knows the table names
from .props import _props  # shared TBLPROPERTIES text, used inside the f-string pieces below

def source_files_sql(s: Settings) -> str:  # builds the CREATE TABLE statement for source_files
    return (  # one SQL string made of the pieces below, byte-for-byte the original text
        "\n"  # starts the statement with a newline, like the original triple-quoted string
        f"        CREATE TABLE IF NOT EXISTS {s.table('source_files')} (\n"  # opens CREATE TABLE for source_files
        "          path STRING NOT NULL, source STRING NOT NULL, contract STRING NOT NULL,\n"  # columns path, source, contract
        "          num_rows BIGINT NOT NULL, size_bytes BIGINT NOT NULL, partition STRING NOT "  # SQL line continues below
        "NULL,\n"  # columns num_rows, size_bytes, partition
        "          ingest_run_id STRING NOT NULL\n"  # column ingest_run_id (STRING, required)
        "        ) USING iceberg TBLPROPERTIES ('format-version' = "  # SQL line continues below
        "'2')\n"  # closes the column list and stores the table as Iceberg and sets table properties
        "        COMMENT 'Every raw file a run read, the contract it matched and its footer row "  # SQL line continues below
        "count.'\n"  # table description stored with the table
        "        "  # closes the original triple-quoted string (its last indent)
    )  # end of the joined pieces

def reconciliation_sql(s: Settings) -> str:  # builds the CREATE TABLE statement for reconciliation
    return (  # one SQL string made of the pieces below, byte-for-byte the original text
        "\n"  # starts the statement with a newline, like the original triple-quoted string
        f"        CREATE TABLE IF NOT EXISTS {s.table('reconciliation')} (\n"  # opens CREATE TABLE for reconciliation
        "          ingest_run_id STRING NOT NULL, source STRING NOT NULL, period_month STRING NOT "  # SQL line continues below
        "NULL,\n"  # columns ingest_run_id, source, period_month
        "          stage STRING NOT NULL COMMENT 'raw_rows | duplicate_* | quarantined_* | out_of_scope_* "  # SQL line continues below
        "| curated_rows | unexplained',\n"  # column stage (STRING, required)
        "          rows BIGINT NOT NULL\n"  # column rows (BIGINT, required)
        "        ) USING iceberg TBLPROPERTIES ('format-version' = "  # SQL line continues below
        "'2')\n"  # closes the column list and stores the table as Iceberg and sets table properties
        "        COMMENT 'Row accounting per run: raw = curated + every explained removal; unexplained "  # SQL line continues below
        "must be 0.'\n"  # table description stored with the table
        "        "  # closes the original triple-quoted string (its last indent)
    )  # end of the joined pieces
