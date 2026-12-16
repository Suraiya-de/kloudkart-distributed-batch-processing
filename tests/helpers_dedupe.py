# Builder for the de-duplication tests: turns tuples into a clickstream frame with the pre-dedupe columns.
def _dedupe_input(spark, rows):  # creates a DataFrame from rows using the columns de-duplication expects
    """Builds a Spark DataFrame from row tuples with the columns the de-duplication step expects."""
    cols = ("event_id string, event_ts timestamp, event_type string, session_id string, "  # event identity columns
            "customer_id bigint, product_id int, price_ghs decimal(12,2), device string, "  # customer, product and price
            "city string, referrer string, order_id string, arrival_partition string, "  # context and arrival columns
            "source_file string")  # the file each copy came from
    return spark.createDataFrame(rows, cols)  # builds the frame with the schema above
