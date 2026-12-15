# The names of the curated and mart tables, and PUBLISHED_TABLES (the tables fast-forwarded on publish).
from __future__ import annotations  # annotations are not evaluated at import time

CURATED_TABLES = ("events", "order_lines", "products", "promotions",  # curated tables, first half
                  "finance_corrections", "quarantine")  # curated tables, second half
MART_TABLES = ("hourly_activity", "promo_performance", "promo_baseline_days",  # marts created by the DDL
               "daily_category_activity")   # the last one is created by migration M001
PUBLISHED_TABLES = CURATED_TABLES + MART_TABLES  # every table that is published (audit tables are not)
