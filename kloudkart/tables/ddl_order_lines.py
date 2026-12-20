# Iceberg DDL pieces for the second half of the order_lines DDL and the joined order_lines_sql.
# Each function returns the exact CREATE TABLE text.
from __future__ import annotations  # annotations are not evaluated at import time

from ..config import Settings  # the settings object that knows the table names
from .ddl_order_lines_head import (
    order_lines_part1,  # part 1 lives in its own small module
)
from .props import (
    _props,  # shared TBLPROPERTIES text, used inside the f-string pieces below
)


def order_lines_part2(s: Settings) -> str:  # part 2 of 2 of the CREATE TABLE statement for order_lines
    """Returns the second half of the order_lines CREATE TABLE text: remaining columns, partitioning, properties."""
    return (  # one SQL string made of the pieces below
        "          promo_code            STRING                 COMMENT 'FREEGIFT marks a zero-priced gift "  # SQL line continues below
        "line',\n"  # column promo_code (STRING)
        "          channel               STRING        NOT NULL COMMENT 'web | app | whatsapp',\n"  # column channel (STRING, required)
        "          city                  STRING,\n"  # column city (STRING)
        "          status                STRING        NOT NULL COMMENT 'delivered | cancelled | returned "  # SQL line continues below
        "| pending (latest export wins)',\n"  # column status (STRING, required)
        "          status_is_final       BOOLEAN       NOT NULL COMMENT 'false while the latest export "  # SQL line continues below
        "still says pending',\n"  # column status_is_final (BOOLEAN, required)
        "          exported_at           TIMESTAMP     NOT NULL COMMENT 'Export the surviving copy came "  # SQL line continues below
        "from',\n"  # column exported_at (TIMESTAMP, required)
        "          export_copies         INT           NOT NULL COMMENT 'How many exports contained this "  # SQL line continues below
        "line (2 = re-exported)',\n"  # column export_copies (INT, required)
        "          source_system         STRING        NOT NULL COMMENT 'legacy | platform order-export "  # SQL line continues below
        "format',\n"  # column source_system (STRING, required)
        "          source_file           STRING        NOT NULL,\n"  # column source_file (STRING, required)
        "          ingest_run_id         STRING        NOT NULL\n"  # column ingest_run_id (STRING, required)
        "        )\n"  # closes the column list
        "        USING iceberg\n"  # stores the table in Iceberg format
        "        PARTITIONED BY (months(order_ts))\n"  # partitions the table by months(order_ts)
        "        TBLPROPERTIES (\n"  # opens the table properties list
        f"          {_props()}\n"  # properties: defaults + extras
        "        )\n"  # closes the properties list
        "        COMMENT 'Every order line, de-duplicated across re-exports, Finance corrections applied. "  # SQL line continues below
        "Grain: (order_id, line_no).'\n"  # table description stored with the table
        "        "  # the indent that ends the statement text
    )  # end of the joined pieces


def order_lines_sql(s: Settings) -> str:  # the whole CREATE TABLE statement for order_lines
    """Returns the full CREATE TABLE text for the order_lines table by joining its two halves."""
    return order_lines_part1(s) + order_lines_part2(s)  # the parts joined in order
