# SQL text for the first half of the order-lines step: raw lines, last purchase per order, Finance corrections.
def orders_raw(ns, s, rid, reps, oleg, oplat, lo) -> str:  # raw order lines and their helper tables
    """Builds SQL that loads raw order lines from both formats, finds last purchases and loads Finance corrections."""
    return (  # the SQL is the concatenation of the lines below
        "\n        CREATE TABLE ol_raw AS\n"  # creates the raw order lines from both export formats
        f"        SELECT order_id || {rid} order_id,"  # selects the legacy columns, with replica-suffixed order id
        " line_no, customer_id::BIGINT customer_id, product_id,\n"  # rest of the same SQL line
        "               quantity, unit_price_ghs,"  # quantities, prices, promo and the recorded timestamp
        " discount_ghs, promo_code, order_ts AS recorded, channel,\n"  # rest of the same SQL line
        "               city, status, exported_at, filename source_file\n"  # city, status, export time and source file
        f"        FROM read_parquet({oleg}, filename=true), {reps}\n"  # reads the legacy order Parquet files, once per replica
        "        UNION ALL\n"  # appends the platform order lines
        f"        SELECT order_id || {rid}, line_no,"  # platform columns; customer id like C0000123 becomes a number
        f" regexp_extract(customer_id, '^C([0-9]{{7}})$', 1)::BIGINT,\n"  # rest of the same SQL line
        "               product_id, quantity,"  # product, quantity, price, discount, promo, timestamp, channel
        " unit_price_ghs, discount_ghs, promo_code, order_ts, channel,\n"  # rest of the same SQL line
        "               city, status, exported_at, filename\n"  # city, status, export time and file name
        f"        FROM read_parquet({oplat}, filename=true), {reps};\n"  # reads the platform order Parquet files, once per replica
        "\n"  # blank line between statements
        "        CREATE TABLE last_buy AS\n"  # creates the last purchase time per order
        "        SELECT order_id, max(event_ts) last_buy FROM"  # from the curated events written above
        f" read_parquet('{ns.out}/events/*/*.parquet')\n"  # rest of the same SQL line
        "        WHERE event_type = 'purchase'\n"  # only purchase events
        f"          AND event_ts >= TIMESTAMP '{lo}' -"  # within the window around the gateway clock-fix boundary hour
        f" INTERVAL 2 HOUR AND event_ts < TIMESTAMP '{lo}' + INTERVAL 1 HOUR\n"  # rest of the same SQL line
        "        GROUP BY ALL;\n"  # one row per order
        "\n"  # blank line between statements
        "        CREATE TABLE corr AS\n"  # creates the Finance corrections table
        "        SELECT DISTINCT trim(order_id) order_id,"  # distinct corrections with trimmed ids and typed line numbers
        " try_cast(line_no AS INT) line_no,\n"  # rest of the same SQL line
        "               try_cast(correct_discount_ghs AS DECIMAL(12,2)) amt\n"  # and the corrected discount as an amount
        f"        FROM read_csv('{s.corrections_file}',"  # reads the corrections CSV with every column as text
        " header=true, all_varchar=true);\n"  # rest of the same SQL line
        "\n"  # blank line between statements
    )  # end of the SQL text
