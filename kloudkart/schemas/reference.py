# Explicit schemas for the reference files: the products catalogue, the promotions CSV and the corrections CSV.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

import pyarrow as pa  # Arrow types for the footer check of products.parquet
from pyspark.sql import types as T  # Spark types for reading

# ----------------------------------------------------------- reference files
PRODUCTS = T.StructType([  # Spark schema of the product catalogue
    T.StructField("product_id", T.IntegerType(), False),  # key, never NULL
    T.StructField("product_name", T.StringType(), True),  # display name
    T.StructField("category", T.StringType(), True),  # top-level category
    T.StructField("subcategory", T.StringType(), True),  # second-level category
    T.StructField("brand", T.StringType(), True),  # brand name
    T.StructField("list_price_ghs", T.DecimalType(12, 2), True),  # list price in cedis
    T.StructField("launched_on", T.DateType(), True),  # launch date
])  # end of the Spark products schema
PRODUCTS_ARROW = pa.schema([  # Arrow schema of the same file, checked against its footer
    pa.field("product_id", pa.int32()),  # key
    pa.field("product_name", pa.string()),  # display name
    pa.field("category", pa.string()),  # top-level category
    pa.field("subcategory", pa.string()),  # second-level category
    pa.field("brand", pa.string()),  # brand name
    pa.field("list_price_ghs", pa.decimal128(12, 2)),  # list price in cedis
    pa.field("launched_on", pa.date32()),  # launch date
])  # end of the Arrow products schema

# CSVs are read as text and cast explicitly, so a malformed value becomes a
# counted, explained rejection instead of a silent NULL.
PROMOTIONS_CSV = T.StructType([  # promotions file, every column as text
    T.StructField(n, T.StringType(), True) for n in (  # one text field per column name
        "promo_code", "promo_name", "category", "hero_product_id",  # identity columns
        "discount_pct", "starts_at_local", "ends_at_local")  # discount and window columns
])  # end of the promotions schema
CORRECTIONS_CSV = T.StructType([  # Finance corrections file, every column as text
    T.StructField(n, T.StringType(), True) for n in (  # one text field per column name
        "order_id", "line_no", "correct_discount_ghs", "reason", "raised_on")  # the five columns
])  # end of the corrections schema
