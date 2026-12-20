# Iceberg DDL pieces for the second half of the promo_performance DDL and the joined promo_performance_sql.
# Each function returns the exact CREATE TABLE text.
from __future__ import annotations  # annotations are not evaluated at import time

from ..config import Settings  # the settings object that knows the table names
from .ddl_promo_head import (
    promo_performance_part1,  # part 1 lives in its own small module
)
from .props import (
    _props,  # shared TBLPROPERTIES text, used inside the f-string pieces below
)


def promo_performance_part2(s: Settings) -> str:  # part 2 of 2 of the CREATE TABLE statement for promo_performance
    """Returns the second half of the promo_performance CREATE TABLE text: lift, grade and pending columns."""
    return (  # one SQL string made of the pieces below
        "          views_lift                 DOUBLE COMMENT 'views / base_views - 1',\n"  # column views_lift (DOUBLE)
        "          orders_lift                DOUBLE,\n"  # column orders_lift (DOUBLE)
        "          net_lift                   DOUBLE,\n"  # column net_lift (DOUBLE)
        "          retail_net_lift            DOUBLE COMMENT 'Lift without bulk buyers: the headline "  # SQL line continues below
        "figure',\n"  # column retail_net_lift (DOUBLE)
        "          incremental_net_ghs        DOUBLE COMMENT 'net_ghs - base_net_ghs',\n"  # column incremental_net_ghs (DOUBLE)
        "          incremental_retail_net_ghs DOUBLE,\n"  # column incremental_retail_net_ghs (DOUBLE)
        "          retail_net_z               DOUBLE COMMENT 'Incremental retail net in baseline standard "  # SQL line continues below
        "deviations',\n"  # column retail_net_z (DOUBLE)
        "          view_to_order              DOUBLE,\n"  # column view_to_order (DOUBLE)
        "          base_view_to_order         DOUBLE,\n"  # column base_view_to_order (DOUBLE)
        "          next_24h_net_ghs           DOUBLE COMMENT 'Net revenue in the 24 h after the window "  # SQL line continues below
        "(pull-forward check)',\n"  # column next_24h_net_ghs (DOUBLE)
        "          base_next_24h_net_ghs      DOUBLE,\n"  # column base_next_24h_net_ghs (DOUBLE)
        "          pending_share              DOUBLE COMMENT 'Share of in-window net revenue whose status "  # SQL line continues below
        "is still pending',\n"  # column pending_share (DOUBLE)
        "          corrections_applied        BIGINT COMMENT 'In-window lines whose discount Finance "  # SQL line continues below
        "corrected',\n"  # column corrections_applied (BIGINT)
        "          ingest_run_id              STRING NOT NULL\n"  # column ingest_run_id (STRING, required)
        "        ) USING iceberg\n"  # closes the column list and stores the table as Iceberg
        f"        TBLPROPERTIES ({_props()})\n"  # opens the table properties list
        "        COMMENT 'One row per promotion: in-window activity vs the same clock window on comparable "  # SQL line continues below
        "ordinary days.'\n"  # table description stored with the table
        "        "  # the indent that ends the statement text
    )  # end of the joined pieces


def promo_performance_sql(s: Settings) -> str:  # the whole CREATE TABLE statement for promo_performance
    """Returns the full CREATE TABLE text for promo_performance by joining its two halves."""
    return promo_performance_part1(s) + promo_performance_part2(s)  # the parts joined in order
