# SQL text for the unified raw events view (legacy and platform exports as one vocabulary).
def raw_view(rid, reps, leg, plat, arrival) -> str:  # view over both clickstream exports
    """Builds SQL for a view merging legacy and platform clickstream files into one set of columns and event names."""
    return (  # the SQL is the concatenation of the lines below
        "\n        CREATE VIEW events_raw AS\n"  # creates the unified raw events view
        f"        SELECT event_id || {rid} event_id,"  # selects the legacy columns: event id with replica suffix, parsed timestamp
        " event_ts::TIMESTAMP event_ts,\n"  # rest of the same SQL line
        "               CASE event_type WHEN 'page_view' THEN"  # maps the legacy event type page_view to view
        " 'view' ELSE event_type END event_type,\n"  # rest of the same SQL line
        f"               session_id || {rid} session_id,"  # session id with replica suffix, customer, product
        " customer_id, product_id,\n"  # rest of the same SQL line
        "               round(price_ghs, 2)::DECIMAL(12,2)"  # price rounded to 2 decimals, device, city, referrer
        " price_ghs, device, city, referrer,\n"  # rest of the same SQL line
        f"               order_id || {rid} order_id,"  # order id with replica suffix, no app version, tagged as legacy
        " NULL::VARCHAR app_version, 'legacy' source_system,\n"  # rest of the same SQL line
        "               event_type source_event_type,"  # original event type, arrival partition and source file
        f" {arrival} arrival_partition, filename source_file\n"  # rest of the same SQL line
        f"        FROM read_parquet({leg}, filename=true), {reps}\n"  # reads the legacy Parquet files, once per replica
        "        UNION ALL\n"  # appends the platform events
        f"        SELECT event_id || {rid}, timezone('UTC',"  # platform columns: suffixed id and UTC timestamp
        " event_ts)::TIMESTAMP,\n"  # rest of the same SQL line
        "               CASE event_type WHEN 'add_to_cart' THEN"  # maps the platform type add_to_cart to cart_add
        " 'cart_add' ELSE event_type END,\n"  # rest of the same SQL line
        f"               session_id || {rid},"  # suffixed session id, zero customer id becomes NULL, product
        " NULLIF(customer_id, 0), product_id,\n"  # rest of the same SQL line
        "               (price_pesewas::DECIMAL(18,0) /"  # price converted from pesewas to GHS
        " 100)::DECIMAL(12,2), device, city, referrer,\n"  # rest of the same SQL line
        f"               order_id || {rid}, app_version,"  # suffixed order id, app version, platform tag, type, arrival, file
        f" 'platform', event_type, {arrival}, filename\n"  # rest of the same SQL line
        f"        FROM read_parquet({plat}, filename=true), {reps};\n    "  # reads the platform Parquet files, once per replica
    )  # end of the SQL text
