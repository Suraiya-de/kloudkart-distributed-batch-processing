# SQL text for the hourly activity tables that feed the promotion report.
def hourly(ns) -> str:  # bulk buyers, hourly events and hourly orders
    """Builds SQL that finds bulk buyers and makes hourly event and order tables per category and overall."""
    return (  # the SQL is the concatenation of the lines below
        "\n        CREATE TABLE bulk AS SELECT customer_id FROM"  # creates the bulk buyers: median quantity of 10 or more
        " order_lines GROUP BY 1\n"  # rest of the same SQL line
        "          HAVING quantile_cont(quantity, 0.5) >= 10;\n"  # (continued) filter on the median quantity
        "        CREATE TABLE ev_h AS\n"  # creates hourly event counts
        "        SELECT date_trunc('hour', event_ts) hour_start,"  # hour and category (ALL for the total)
        " coalesce(category, 'ALL') category,\n"  # rest of the same SQL line
        "               count(*) FILTER (WHERE event_type = 'view') AS views,\n"  # views
        "               count(*) FILTER (WHERE event_type = 'cart_add') cart_adds,\n"  # cart additions
        "               count(*) FILTER (WHERE event_type = 'purchase') purchase_events\n"  # purchase events
        f"        FROM read_parquet('{ns.out}/events/*/*.parquet')\n"  # read from the curated events Parquet
        "        GROUP BY GROUPING SETS ((1, category), (1))\n"  # per hour and category, and per hour overall
        "        HAVING NOT (GROUPING(category) = 0 AND category IS NULL);\n"  # drops the NULL-category group that is not the total
        "        CREATE TABLE ol_h AS\n"  # creates hourly order figures
        "        SELECT date_trunc('hour', order_ts) hour_start,"  # hour and category (ALL for the total)
        " coalesce(category, 'ALL') category,\n"  # rest of the same SQL line
        "               count(DISTINCT order_id) FILTER (WHERE status != 'cancelled') orders,\n"  # orders that were not cancelled
        "               sum(net_ghs) FILTER (WHERE status IN"  # net revenue of delivered and pending lines
        " ('delivered','pending')) net_ghs,\n"  # rest of the same SQL line
        "               sum(net_ghs) FILTER (WHERE status IN ('delivered','pending')\n"  # bulk-customer revenue, same status filter
        "                                    AND customer_id IN"  # (continued) customers from the bulk list
        " (SELECT customer_id FROM bulk)) bulk_net_ghs\n"  # rest of the same SQL line
        "        FROM order_lines GROUP BY GROUPING SETS ((1,"  # from the order lines, per hour and category and overall
        " category), (1));\n    "  # rest of the same SQL line
    )  # end of the SQL text
