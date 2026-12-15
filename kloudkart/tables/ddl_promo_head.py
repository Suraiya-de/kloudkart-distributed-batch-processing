# Iceberg DDL pieces for the first half of the promo_performance DDL.
# Each function returns exact CREATE TABLE text, byte-for-byte what the old tables.py built.
from __future__ import annotations  # annotations are not evaluated at import time

from ..config import Settings  # the settings object that knows the table names
from .props import _props  # shared TBLPROPERTIES text, used inside the f-string pieces below

def promo_performance_part1(s: Settings) -> str:  # part 1 of 2 of the CREATE TABLE statement for promo_performance
    return (  # one SQL string made of the pieces below, byte-for-byte the original text
        "\n"  # starts the statement with a newline, like the original triple-quoted string
        f"        CREATE TABLE IF NOT EXISTS {s.table('promo_performance')} (\n"  # opens CREATE TABLE for promo_performance
        "          promo_code                 STRING NOT NULL,\n"  # column promo_code (STRING, required)
        "          promo_name                 STRING,\n"  # column promo_name (STRING)
        "          category                   STRING NOT NULL COMMENT 'Category on promotion, or "  # SQL line continues below
        "ALL',\n"  # column category (STRING, required)
        "          kind                       STRING NOT NULL COMMENT 'flash | day',\n"  # column kind (STRING, required)
        "          discount_pct               INT,\n"  # column discount_pct (INT)
        "          starts_at                  TIMESTAMP NOT NULL,\n"  # column starts_at (TIMESTAMP, required)
        "          ends_at                    TIMESTAMP NOT NULL,\n"  # column ends_at (TIMESTAMP, required)
        "          baseline_days              INT NOT NULL COMMENT 'Comparable ordinary days used (see "  # SQL line continues below
        "promo_baseline_days)',\n"  # column baseline_days (INT, required)
        "          views                      BIGINT, cart_adds BIGINT, purchase_events "  # SQL line continues below
        "BIGINT,\n"  # columns views, cart_adds, purchase_events
        "          orders                     BIGINT, bulk_orders BIGINT, units BIGINT,\n"  # columns orders, bulk_orders, units
        "          gross_ghs                  DECIMAL(38,2), discount_ghs DECIMAL(38,2),\n"  # columns gross_ghs, discount_ghs
        "          net_ghs                    DECIMAL(38,2) COMMENT 'Revenue net of discount inside the "  # SQL line continues below
        "window',\n"  # column net_ghs (DECIMAL(38,2))
        "          retail_net_ghs             DECIMAL(38,2) COMMENT 'net_ghs without bulk "  # SQL line continues below
        "buyers',\n"  # column retail_net_ghs (DECIMAL(38,2))
        "          base_views                 DOUBLE, base_cart_adds DOUBLE, base_purchase_events "  # SQL line continues below
        "DOUBLE,\n"  # columns base_views, base_cart_adds, base_purchase_events
        "          base_orders                DOUBLE, base_gross_ghs DOUBLE, base_discount_ghs "  # SQL line continues below
        "DOUBLE,\n"  # columns base_orders, base_gross_ghs, base_discount_ghs
        "          base_net_ghs               DOUBLE, base_retail_net_ghs DOUBLE,\n"  # columns base_net_ghs, base_retail_net_ghs
    )  # end of the joined pieces
