# Iceberg DDL pieces for the products and promotions reference tables.
# Each function returns exact CREATE TABLE text, byte-for-byte what the old tables.py built.
from __future__ import annotations  # annotations are not evaluated at import time

from ..config import Settings  # the settings object that knows the table names
from .props import _props  # shared TBLPROPERTIES text, used inside the f-string pieces below

def products_sql(s: Settings) -> str:  # builds the CREATE TABLE statement for products
    return (  # one SQL string made of the pieces below, byte-for-byte the original text
        "\n"  # starts the statement with a newline, like the original triple-quoted string
        f"        CREATE TABLE IF NOT EXISTS {s.table('products')} (\n"  # opens CREATE TABLE for products
        "          product_id     INT NOT NULL,\n"  # column product_id (INT, required)
        "          product_name   STRING,\n"  # column product_name (STRING)
        "          category       STRING,\n"  # column category (STRING)
        "          subcategory    STRING,\n"  # column subcategory (STRING)
        "          brand          STRING,\n"  # column brand (STRING)
        "          list_price_ghs DECIMAL(12,2),\n"  # column list_price_ghs (DECIMAL(12,2))
        "          launched_on    DATE,\n"  # column launched_on (DATE)
        "          ingest_run_id  STRING NOT NULL\n"  # column ingest_run_id (STRING, required)
        "        ) USING iceberg\n"  # closes the column list and stores the table as Iceberg
        f"        TBLPROPERTIES ({_props()})\n"  # opens the table properties list
        "        COMMENT 'Product catalogue as exported (1,200 products).'\n"  # table description stored with the table
        "        "  # closes the original triple-quoted string (its last indent)
    )  # end of the joined pieces

def promotions_sql(s: Settings) -> str:  # builds the CREATE TABLE statement for promotions
    return (  # one SQL string made of the pieces below, byte-for-byte the original text
        "\n"  # starts the statement with a newline, like the original triple-quoted string
        f"        CREATE TABLE IF NOT EXISTS {s.table('promotions')} (\n"  # opens CREATE TABLE for promotions
        "          promo_code      STRING    NOT NULL,\n"  # column promo_code (STRING, required)
        "          promo_name      STRING,\n"  # column promo_name (STRING)
        "          category        STRING    NOT NULL COMMENT 'Catalogue category, or ALL for "  # SQL line continues below
        "site-wide',\n"  # column category (STRING, required)
        "          hero_product_id INT,\n"  # column hero_product_id (INT)
        "          discount_pct    INT,\n"  # column discount_pct (INT)
        "          starts_at       TIMESTAMP NOT NULL COMMENT 'Window start, UTC (= Ghana "  # SQL line continues below
        "local)',\n"  # column starts_at (TIMESTAMP, required)
        "          ends_at         TIMESTAMP NOT NULL COMMENT 'Window end, exclusive',\n"  # column ends_at (TIMESTAMP, required)
        "          kind            STRING    NOT NULL COMMENT 'flash (2 h) | day (Black Friday)',\n"  # column kind (STRING, required)
        "          ingest_run_id   STRING    NOT NULL\n"  # column ingest_run_id (STRING, required)
        "        ) USING iceberg\n"  # closes the column list and stores the table as Iceberg
        f"        TBLPROPERTIES ({_props()})\n"  # opens the table properties list
        "        COMMENT 'Marketing promotion calendar.'\n"  # table description stored with the table
        "        "  # closes the original triple-quoted string (its last indent)
    )  # end of the joined pieces
