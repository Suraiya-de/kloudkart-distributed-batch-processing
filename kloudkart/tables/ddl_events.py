# Iceberg DDL pieces for the second half of the events DDL and the joined events_sql.
# Each function returns the exact CREATE TABLE text.
from __future__ import annotations  # annotations are not evaluated at import time

from ..config import Settings  # the settings object that knows the table names
from .ddl_events_head import events_part1  # part 1 lives in its own small module
from .props import (
    _props,  # shared TBLPROPERTIES text, used inside the f-string pieces below
)


# events: hash-clustered by partition, no sort within files (measured
# in ADR-002: the sort cost 43 % of write time and bought no pruning).
def events_part2(s: Settings) -> str:  # part 2 of 2 of the CREATE TABLE statement for events
    """Returns the second half of the events CREATE TABLE text: lineage columns, partitioning and properties."""
    return (  # one SQL string made of the pieces below
        "          order_id          STRING             COMMENT 'Set on purchase events only; joins to "  # SQL line continues below
        "order_lines.order_id',\n"  # column order_id (STRING)
        "          app_version       STRING             COMMENT 'New platform only',\n"  # column app_version (STRING)
        "          source_system     STRING    NOT NULL COMMENT 'legacy | platform',\n"  # column source_system (STRING, required)
        "          source_event_type STRING    NOT NULL COMMENT 'Event name exactly as exported, kept for "  # SQL line continues below
        "audit',\n"  # column source_event_type (STRING, required)
        "          arrival_partition STRING    NOT NULL COMMENT 'Raw folder the row arrived in (ingest day "  # SQL line continues below
        "or legacy month)',\n"  # column arrival_partition (STRING, required)
        "          source_file       STRING    NOT NULL COMMENT 'Raw file of the copy that was kept (the "  # SQL line continues below
        "first to arrive)',\n"  # column source_file (STRING, required)
        "          copies_received   INT       NOT NULL COMMENT 'How many copies of this event the exports "  # SQL line continues below
        "contained (2 = re-sent)',\n"  # column copies_received (INT, required)
        "          ingest_run_id     STRING    NOT NULL\n"  # column ingest_run_id (STRING, required)
        "        )\n"  # closes the column list
        "        USING iceberg\n"  # stores the table in Iceberg format
        "        PARTITIONED BY (months(event_ts))\n"  # partitions the table by months(event_ts)
        "        TBLPROPERTIES (\n"  # opens the table properties list
        f"          {_props({'write.parquet.row-group-size-bytes': str(32 * 1024 * 1024)})}\n"  # properties: defaults + extras
        "        )\n"  # closes the properties list
        "        COMMENT 'Every storefront event, both platforms, de-duplicated, one vocabulary. Grain: "  # SQL line continues below
        "one row per event.'\n"  # table description stored with the table
        "        "  # the indent that ends the statement text
    )  # end of the joined pieces


def events_sql(s: Settings) -> str:  # the whole CREATE TABLE statement for events
    """Returns the full CREATE TABLE text for the events table by joining its two halves."""
    return events_part1(s) + events_part2(s)  # the parts joined in order
