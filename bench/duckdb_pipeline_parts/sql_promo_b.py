# SQL text for the second half of the promotion report: sums per window, baselines and the CSV export.
def promo_b(ns) -> str:  # per-window sums and the final promotion table
    """Builds SQL that sums events and orders per window, compares to baselines and writes promo_performance.csv."""
    return (  # the SQL is the concatenation of the lines below
        "        CREATE TABLE w_sum AS\n"  # creates the event sums per window
        "          SELECT w.promo_code, w.off,\n"  # promo and offset, then views
        "                 coalesce(sum(e.views), 0) AS views, coalesce(sum(e.cart_adds), 0) cart_adds,\n"  # cart additions
        "                 coalesce(sum(e.purchase_events), 0) purchase_events\n"  # and purchase events
        "          FROM windows w LEFT JOIN ev_h e ON"  # from windows joined to the hourly events of the category
        " e.category = w.category\n"  # rest of the same SQL line
        "               AND e.hour_start >= w.starts_at AND e.hour_start < w.ends_at\n"  # (continued) hours inside the window
        "          GROUP BY ALL;\n"  # grouped by every non-aggregate column
        "        CREATE TABLE w_ord AS\n"  # creates the order sums per window
        "          SELECT w.promo_code, w.off, coalesce(sum(o.orders), 0) orders,\n"  # promo and offset, orders
        "                 coalesce(sum(o.net_ghs), 0) net_ghs,"  # net revenue and bulk revenue
        " coalesce(sum(o.bulk_net_ghs), 0) bulk_net_ghs\n"  # rest of the same SQL line
        "          FROM windows w LEFT JOIN ol_h o ON"  # from windows joined to the hourly orders of the category
        " o.category = w.category\n"  # rest of the same SQL line
        "               AND o.hour_start >= w.starts_at AND o.hour_start < w.ends_at\n"  # (continued) hours inside the window
        "          GROUP BY ALL;\n"  # grouped by every non-aggregate column
        "        CREATE TABLE promo_perf AS\n"  # creates the promotion performance table
        "          WITH x AS (SELECT * FROM w_sum JOIN w_ord USING"  # x combines event and order sums per window
        " (promo_code, off))\n"  # rest of the same SQL line
        "          SELECT i.promo_code, i.views,"  # promotion window figures: views, carts, purchases, orders
        " i.cart_adds, i.purchase_events, i.orders, i.net_ghs,\n"  # rest of the same SQL line
        "                 i.net_ghs - i.bulk_net_ghs retail_net_ghs,\n"  # net revenue and retail revenue (net minus bulk)
        "                 count(b.off) baseline_days, avg(b.views)"  # baseline day count and baseline averages
        " base_views, avg(b.orders) base_orders,\n"  # rest of the same SQL line
        "                 avg(b.net_ghs) base_net_ghs, avg(b.net_ghs"  # average baseline net and retail revenue
        " - b.bulk_net_ghs) base_retail_net_ghs\n"  # rest of the same SQL line
        "          FROM x i LEFT JOIN x b ON b.promo_code ="  # joins each promotion window to its baseline windows
        " i.promo_code AND b.off != 0\n"  # rest of the same SQL line
        "          WHERE i.off = 0 GROUP BY ALL ORDER BY 1;\n"  # keeps the promotion windows, one row per promo
        f"        COPY promo_perf TO '{ns.out}/promo_performance.csv' (HEADER);\n    "  # writes the table as CSV with a header
    )  # end of the SQL text
