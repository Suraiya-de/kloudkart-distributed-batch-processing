# Iceberg DDL pieces for the first half of the order_lines DDL.
# Each function returns exact CREATE TABLE text, byte-for-byte what the old tables.py built.
from __future__ import annotations  # annotations are not evaluated at import time

from ..config import Settings  # the settings object that knows the table names
from .props import _props  # shared TBLPROPERTIES text, used inside the f-string pieces below

def order_lines_part1(s: Settings) -> str:  # part 1 of 2 of the CREATE TABLE statement for order_lines
    return (  # one SQL string made of the pieces below, byte-for-byte the original text
        "\n"  # starts the statement with a newline, like the original triple-quoted string
        f"        CREATE TABLE IF NOT EXISTS {s.table('order_lines')} (\n"  # opens CREATE TABLE for order_lines
        "          order_id              STRING        NOT NULL,\n"  # column order_id (STRING, required)
        "          line_no               INT           NOT NULL,\n"  # column line_no (INT, required)
        "          order_ts              TIMESTAMP     NOT NULL COMMENT 'When the order was placed, UTC, "  # SQL line continues below
        "gateway clock skew removed',\n"  # column order_ts (TIMESTAMP, required)
        "          order_date            DATE          NOT NULL,\n"  # column order_date (DATE, required)
        "          order_ts_recorded     TIMESTAMP     NOT NULL COMMENT 'order_ts exactly as "  # SQL line continues below
        "exported',\n"  # column order_ts_recorded (TIMESTAMP, required)
        "          ts_correction_seconds INT           NOT NULL COMMENT 'order_ts - order_ts_recorded, "  # SQL line continues below
        "seconds (0 or -3600)',\n"  # column ts_correction_seconds (INT, required)
        "          customer_id           BIGINT        NOT NULL COMMENT 'Numeric id on both systems "  # SQL line continues below
        "(platform C0001234 -> 1234)',\n"  # column customer_id (BIGINT, required)
        "          product_id            INT           NOT NULL,\n"  # column product_id (INT, required)
        "          category              STRING                 COMMENT 'Catalogue category of product_id',\n"  # column category (STRING)
        "          quantity              INT           NOT NULL,\n"  # column quantity (INT, required)
        "          unit_price_ghs        DECIMAL(12,2) NOT NULL,\n"  # column unit_price_ghs (DECIMAL(12,2), required)
        "          gross_ghs             DECIMAL(14,2) NOT NULL COMMENT 'quantity x "  # SQL line continues below
        "unit_price_ghs',\n"  # column gross_ghs (DECIMAL(14,2), required)
        "          discount_ghs          DECIMAL(12,2) NOT NULL COMMENT 'Discount after Finance "  # SQL line continues below
        "corrections',\n"  # column discount_ghs (DECIMAL(12,2), required)
        "          discount_ghs_exported DECIMAL(12,2) NOT NULL COMMENT 'Discount exactly as the order "  # SQL line continues below
        "system exported it',\n"  # column discount_ghs_exported (DECIMAL(12,2), required)
        "          net_ghs               DECIMAL(14,2) NOT NULL COMMENT 'gross_ghs - discount_ghs: revenue "  # SQL line continues below
        "net of discount',\n"  # column net_ghs (DECIMAL(14,2), required)
    )  # end of the joined pieces
