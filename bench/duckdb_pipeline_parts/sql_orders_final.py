# SQL text for the second half of the order-lines step: clock fix, de-duplication, corrections and the Parquet write.
from kloudkart import config as C  # project constants (gateway clock-skew settings)


def orders_final(ns, lo) -> str:  # curated order lines and their Parquet export
    """Builds SQL that fixes gateway clock skew, keeps each line's latest export, applies corrections, writes Parquet"""
    return (  # the SQL is the concatenation of the lines below
        "        CREATE TABLE order_lines AS\n"  # creates the curated order lines
        "        WITH o AS (\n"  # CTE o: raw lines with the gateway clock correction
        "          SELECT r.*,\n"  # selects every raw column
        f"            CASE WHEN channel = '{C.GATEWAY_SKEW_CHANNEL}'\n"  # adds the clock correction, only for the gateway channel
        "                  AND (recorded - INTERVAL"  # whose shifted date falls in the skew period
        f" {C.GATEWAY_SKEW_SECONDS} SECOND)::DATE\n"  # rest of the same SQL line
        "                      BETWEEN DATE"  # (continued) between the first and last skew day
        f" '{C.GATEWAY_SKEW_FROM}' AND DATE '{C.GATEWAY_SKEW_UNTIL}'\n"  # rest of the same SQL line
        "                  AND NOT (recorded >= TIMESTAMP"  # except purchases at the boundary hour that match an event
        f" '{lo}' AND recorded < TIMESTAMP '{lo}' + INTERVAL 1 HOUR\n"  # rest of the same SQL line
        "                           AND epoch(recorded) -"  # (continued) placed within two minutes of the last purchase
        " epoch(b.last_buy) BETWEEN 0 AND 120)\n"  # rest of the same SQL line
        f"                 THEN -{C.GATEWAY_SKEW_SECONDS} ELSE 0"  # the correction is minus the skew seconds, else zero
        " END ts_correction_seconds\n"  # rest of the same SQL line
        "          FROM ol_raw r LEFT JOIN last_buy b USING (order_id)\n"  # from the raw lines with the last purchase time
        "        ), d AS (\n"  # CTE d: counts and ranks the export copies of each line
        "          SELECT *, count(*) OVER w export_copies,\n"  # all columns, plus the number of copies of the line
        "                 row_number() OVER (PARTITION BY order_id, line_no\n"  # and a rank per line
        "                                    ORDER BY"  # (continued) newest export first, latest file as tie-breaker
        " exported_at DESC, source_file DESC) rn\n"  # rest of the same SQL line
        "          FROM o WINDOW w AS (PARTITION BY order_id, line_no)\n"  # from o, with a window per order line
        "        )\n"  # closes d
        "        SELECT d.order_id, d.line_no, recorded +"  # final columns: ids and the corrected timestamp
        " to_seconds(ts_correction_seconds) order_ts,\n"  # rest of the same SQL line
        "               d.customer_id, d.product_id, p.category,"  # customer, product, category, quantity, unit price
        " d.quantity, d.unit_price_ghs,\n"  # rest of the same SQL line
        "               (d.quantity * d.unit_price_ghs)::DECIMAL(14,2) gross_ghs,\n"  # gross amount
        "               coalesce(c.amt, d.discount_ghs)"  # corrected discount (if any) and the exported discount
        " discount_ghs, d.discount_ghs discount_ghs_exported,\n"  # rest of the same SQL line
        "               (d.quantity * d.unit_price_ghs -"  # net amount after the corrected discount
        " coalesce(c.amt, d.discount_ghs))::DECIMAL(14,2) net_ghs,\n"  # rest of the same SQL line
        "               d.promo_code, d.channel, d.city, d.status, d.export_copies\n"  # promo, channel, city, status and copy count
        "        FROM d LEFT JOIN products p USING (product_id)\n"  # joined to the products for the category
        "        LEFT JOIN corr c ON c.order_id = d.order_id AND c.line_no = d.line_no\n"  # joined to the Finance corrections
        "        WHERE rn = 1;\n"  # keeps only the newest export of each line
        "\n"  # blank line between statements
        "        COPY (SELECT *, strftime(order_ts, '%Y-%m')"  # writes the order lines as Parquet partitioned by month
        " AS month FROM order_lines)\n"  # rest of the same SQL line (AS is required: DuckDB 1.4 rejects a bare month alias)
        f"          TO '{ns.out}/order_lines' (FORMAT parquet, COMPRESSION"  # (continued) zstd compressed
        " zstd, PARTITION_BY (month));\n    "  # rest of the same SQL line
    )  # end of the SQL text
