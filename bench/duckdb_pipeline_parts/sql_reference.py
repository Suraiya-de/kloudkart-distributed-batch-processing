# SQL text for the DuckDB pipeline's reference tables and the duplicate-key table, plus the arrival-partition expression.


# SQL expression that derives the arrival partition (ingest date or year-month) from the file name.
ARRIVAL = """CASE WHEN filename LIKE '%ingest_date=%'
                      THEN regexp_extract(filename, 'ingest_date=([0-9-]{10})', 1)
                      ELSE regexp_extract(filename, 'year=([0-9]{4})', 1) || '-' ||
                           regexp_extract(filename, 'month=([0-9]{2})', 1) END"""  # the expression is used inside the raw events view


def reference(s) -> str:  # products and promotions lookup tables
    """Builds SQL that creates the products table from Parquet and the promotions table from CSV with typed columns."""
    return (  # the SQL is the concatenation of the lines below
        "\n        CREATE TABLE products AS SELECT"  # creates the products lookup: id, category and list price typed
        " product_id::INT product_id, category,\n"  # rest of the same SQL line
        "            list_price_ghs::DECIMAL(12,2) list_price_ghs\n"  # (continued) list price as a 2-decimal amount
        f"        FROM read_parquet('{s.products_file}');\n"  # reads the products Parquet file
        "        CREATE TABLE promos AS SELECT promo_code,"  # creates the promotions table: code, name, category
        " promo_name, category,\n"  # rest of the same SQL line
        "            discount_pct::INT discount_pct,\n"  # discount percent as an integer
        "            strptime(starts_at_local, '%Y-%m-%d %H:%M') starts_at,\n"  # start time parsed from the local-time text
        "            strptime(ends_at_local, '%Y-%m-%d %H:%M') ends_at\n"  # end time parsed from the local-time text
        f"        FROM read_csv('{s.promotions_file}',"  # reads the promotions CSV with every column as text
        " header=true, all_varchar=true);\n    "  # rest of the same SQL line
    )  # end of the SQL text


def dup_keys() -> str:  # table of event ids received more than once
    """Builds SQL listing event ids received more than once, with the copy to keep and the copy count."""
    return (  # the SQL is the concatenation of the lines below
        "\n        CREATE TABLE dup AS\n"  # creates the table of event ids that appear more than once
        "        SELECT event_id, min(arrival_partition || '|' ||"  # keeps the first-arriving copy per id as its key
        " source_file) keep_key,\n"  # rest of the same SQL line
        "               count(*)::INT copies_received\n"  # and counts how many copies were received
        "        FROM events_raw GROUP BY event_id HAVING count(*) > 1;\n    "  # groups by id and keeps only the duplicated ids
    )  # end of the SQL text
