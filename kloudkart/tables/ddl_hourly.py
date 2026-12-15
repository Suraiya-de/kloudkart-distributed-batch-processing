# Iceberg DDL pieces for the hourly_activity mart.
# Each function returns exact CREATE TABLE text, byte-for-byte what the old tables.py built.
from __future__ import annotations  # annotations are not evaluated at import time

from ..config import Settings  # the settings object that knows the table names
from .props import _props  # shared TBLPROPERTIES text, used inside the f-string pieces below

def hourly_activity_sql(s: Settings) -> str:  # builds the CREATE TABLE statement for hourly_activity
    return (  # one SQL string made of the pieces below, byte-for-byte the original text
        "\n"  # starts the statement with a newline, like the original triple-quoted string
        f"        CREATE TABLE IF NOT EXISTS {s.table('hourly_activity')} (\n"  # opens CREATE TABLE for hourly_activity
        "          hour_start        TIMESTAMP NOT NULL,\n"  # column hour_start (TIMESTAMP, required)
        "          category          STRING    NOT NULL COMMENT 'A catalogue category, or ALL (whole "  # SQL line continues below
        "site)',\n"  # column category (STRING, required)
        "          views             BIGINT NOT NULL,\n"  # column views (BIGINT, required)
        "          searches          BIGINT NOT NULL COMMENT 'Searches have no product, so they appear "  # SQL line continues below
        "under ALL only',\n"  # column searches (BIGINT, required)
        "          cart_adds         BIGINT NOT NULL,\n"  # column cart_adds (BIGINT, required)
        "          wishlists         BIGINT NOT NULL,\n"  # column wishlists (BIGINT, required)
        "          purchase_events   BIGINT NOT NULL,\n"  # column purchase_events (BIGINT, required)
        "          orders            BIGINT NOT NULL COMMENT 'Distinct non-cancelled orders with a line in "  # SQL line continues below
        "scope',\n"  # column orders (BIGINT, required)
        "          bulk_orders       BIGINT NOT NULL COMMENT 'Part of orders placed by bulk buyers "  # SQL line continues below
        "(resellers)',\n"  # column bulk_orders (BIGINT, required)
        "          order_lines       BIGINT NOT NULL COMMENT 'Non-cancelled lines',\n"  # column order_lines (BIGINT, required)
        "          units             BIGINT NOT NULL COMMENT 'Units on delivered + pending lines',\n"  # column units (BIGINT, required)
        "          gross_ghs         DECIMAL(28,2) NOT NULL,\n"  # column gross_ghs (DECIMAL(28,2), required)
        "          discount_ghs      DECIMAL(28,2) NOT NULL,\n"  # column discount_ghs (DECIMAL(28,2), required)
        "          net_ghs           DECIMAL(28,2) NOT NULL COMMENT 'Revenue net of discount: delivered + "  # SQL line continues below
        "pending lines',\n"  # column net_ghs (DECIMAL(28,2), required)
        "          bulk_net_ghs      DECIMAL(28,2) NOT NULL COMMENT 'Part of net_ghs from bulk "  # SQL line continues below
        "buyers',\n"  # column bulk_net_ghs (DECIMAL(28,2), required)
        "          returned_net_ghs  DECIMAL(28,2) NOT NULL,\n"  # column returned_net_ghs (DECIMAL(28,2), required)
        "          cancelled_net_ghs DECIMAL(28,2) NOT NULL,\n"  # column cancelled_net_ghs (DECIMAL(28,2), required)
        "          pending_net_ghs   DECIMAL(28,2) NOT NULL COMMENT 'Part of net_ghs whose status was "  # SQL line continues below
        "still pending',\n"  # column pending_net_ghs (DECIMAL(28,2), required)
        "          corrected_lines   BIGINT NOT NULL COMMENT 'Booked lines whose discount Finance "  # SQL line continues below
        "corrected',\n"  # column corrected_lines (BIGINT, required)
        "          ingest_run_id     STRING NOT NULL\n"  # column ingest_run_id (STRING, required)
        "        ) USING iceberg\n"  # closes the column list and stores the table as Iceberg
        "        PARTITIONED BY (years(hour_start))\n"  # partitions the table by years(hour_start)
        f"        TBLPROPERTIES ({_props()})\n"  # opens the table properties list
        "        COMMENT 'Storefront and order activity per hour and category. Source of promotion windows "  # SQL line continues below
        "and baselines.'\n"  # table description stored with the table
        "        "  # closes the original triple-quoted string (its last indent)
    )  # end of the joined pieces
