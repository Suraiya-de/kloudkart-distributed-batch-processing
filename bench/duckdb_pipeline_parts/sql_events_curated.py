# SQL text that writes the curated events (duplicates removed, plausible timestamps only) as Parquet.
from kloudkart import config as C  # project constants (earliest plausible timestamp)


def curated(ns) -> str:  # COPY of the curated events
    """Builds SQL that drops duplicate, unknown-type and implausibly old events and writes them as Parquet by month."""
    return (  # the SQL is the concatenation of the lines below
        "\n        COPY (\n"  # writes the curated events as Parquet
        "          SELECT e.*, p.category,"  # selects every column plus category and copies received
        " coalesce(d.copies_received, 1) copies_received,\n"  # rest of the same SQL line
        "                 strftime(e.event_ts, '%Y-%m') AS month\n"  # and the month used for partitioning
        "          FROM events_raw e\n"  # from the raw events
        "          LEFT JOIN dup d USING (event_id)\n"  # joined to the duplicate keys
        "          LEFT JOIN products p USING (product_id)\n"  # joined to the products for the category
        "          WHERE (d.event_id IS NULL OR"  # keeps rows that are not duplicates or are the kept copy
        " e.arrival_partition || '|' || e.source_file = d.keep_key)\n"  # rest of the same SQL line
        "            AND e.event_type IN"  # and whose type belongs to the event vocabulary
        " ('view','search','cart_add','wishlist','purchase')\n"  # rest of the same SQL line
        f"            AND e.event_ts >= TIMESTAMP '{C.EARLIEST_PLAUSIBLE}'\n"  # and whose timestamp is plausible
        f"        ) TO '{ns.out}/events' (FORMAT parquet,"  # closes the query and writes zstd Parquet partitioned by month
        " COMPRESSION zstd, PARTITION_BY (month));\n    "  # rest of the same SQL line
    )  # end of the SQL text
