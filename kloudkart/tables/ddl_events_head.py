# Iceberg DDL pieces for the first half of the events DDL.
# Each function returns exact CREATE TABLE text, byte-for-byte what the old tables.py built.
from __future__ import annotations  # annotations are not evaluated at import time

from ..config import Settings  # the settings object that knows the table names
from .props import _props  # shared TBLPROPERTIES text, used inside the f-string pieces below

def events_part1(s: Settings) -> str:  # part 1 of 2 of the CREATE TABLE statement for events
    return (  # one SQL string made of the pieces below, byte-for-byte the original text
        "\n"  # starts the statement with a newline, like the original triple-quoted string
        f"        CREATE TABLE IF NOT EXISTS {s.table('events')} (\n"  # opens CREATE TABLE for events
        "          event_id          STRING    NOT NULL COMMENT 'Exporter event id; unique after "  # SQL line continues below
        "de-duplication',\n"  # column event_id (STRING, required)
        "          event_ts          TIMESTAMP NOT NULL COMMENT 'When the shopper acted, UTC (= Ghana "  # SQL line continues below
        "local time)',\n"  # column event_ts (TIMESTAMP, required)
        "          event_date        DATE      NOT NULL COMMENT 'event_ts as a calendar date, for simple "  # SQL line continues below
        "day filters',\n"  # column event_date (DATE, required)
        "          event_type        STRING    NOT NULL COMMENT 'view | search | cart_add | wishlist | "  # SQL line continues below
        "purchase (one vocabulary across both platforms)',\n"  # column event_type (STRING, required)
        "          session_id        STRING             COMMENT 'Storefront session id as exported (prefix "  # SQL line continues below
        "differs by platform)',\n"  # column session_id (STRING)
        "          customer_id       BIGINT             COMMENT 'Numeric customer id; NULL for anonymous "  # SQL line continues below
        "shoppers on both platforms',\n"  # column customer_id (BIGINT)
        "          product_id        INT                COMMENT 'NULL for searches',\n"  # column product_id (INT)
        "          category          STRING             COMMENT 'Catalogue category of product_id; NULL "  # SQL line continues below
        "for searches',\n"  # column category (STRING)
        "          price_ghs         DECIMAL(12,2)      COMMENT 'Price shown to the shopper, cedis (promo "  # SQL line continues below
        "price during a promotion)',\n"  # column price_ghs (DECIMAL(12,2))
        "          device            STRING,\n"  # column device (STRING)
        "          city              STRING,\n"  # column city (STRING)
        "          referrer          STRING,\n"  # column referrer (STRING)
    )  # end of the joined pieces
