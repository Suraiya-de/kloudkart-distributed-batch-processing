"""Explicit schemas and contracts for every source the generator writes.

No source is ever read with schema inference or schema merging. Each raw
export has one or more *contract versions*: the exact physical schema (column
names and Parquet logical types) a file must have to be read with a given
Spark schema. The storefront changed platforms in July 2025, so clickstream and
order exports each have a "legacy" and a "platform" version.

Why both a Spark schema and an Arrow schema per contract: Spark, given an
explicit schema, silently returns NULL for a column that is missing from a
file (for example one that was renamed). That is exactly how a changed export
would turn into wrong numbers without an error. So before Spark reads a file,
its Parquet footer is compared against the Arrow form of the contract
(contracts.py) and any file that matches no contract stops the run.
"""

from __future__ import annotations

from dataclasses import dataclass

import pyarrow as pa
from pyspark.sql import types as T


@dataclass(frozen=True)
class Contract:
    """One accepted physical layout of a raw export."""

    source: str           # "clickstream" | "orders"
    version: str          # "legacy" | "platform"
    arrow: pa.Schema      # what the Parquet footer must say
    spark: T.StructType   # the explicit schema Spark reads it with
    description: str

    @property
    def key(self) -> str:
        return f"{self.source}/{self.version}"


def _contract(source: str, version: str, description: str,
              cols: list[tuple[str, pa.DataType, T.DataType]]) -> Contract:
    return Contract(
        source=source,
        version=version,
        description=description,
        arrow=pa.schema([pa.field(n, a) for n, a, _ in cols]),
        spark=T.StructType([T.StructField(n, s, True) for n, _, s in cols]),
    )


# --------------------------------------------------------------- clickstream
# Common columns, in the order the exporters write them.
_EV_HEAD = [
    ("event_id", pa.string(), T.StringType()),
    ("session_id", pa.string(), T.StringType()),
    ("customer_id", pa.int64(), T.LongType()),
    ("product_id", pa.int32(), T.IntegerType()),
    ("event_type", pa.string(), T.StringType()),
]
_EV_TAIL = [
    ("device", pa.string(), T.StringType()),
    ("city", pa.string(), T.StringType()),
    ("referrer", pa.string(), T.StringType()),
    ("order_id", pa.string(), T.StringType()),
]

CLICKSTREAM_LEGACY = _contract(
    "clickstream", "legacy",
    "Old storefront (to 2025-07-11). Folders year=/month= by month of arrival. "
    "Naive local timestamps, prices in cedis as floating point, anonymous "
    "shoppers have a NULL customer_id, event names page_view/cart_add.",
    _EV_HEAD + [
        ("event_ts", pa.timestamp("us"), T.TimestampNTZType()),
        ("price_ghs", pa.float64(), T.DoubleType()),
    ] + _EV_TAIL,
)

CLICKSTREAM_PLATFORM = _contract(
    "clickstream", "platform",
    "New platform (from 2025-07-14). Folders ingest_date= by day of arrival. "
    "UTC timestamps, prices in integer pesewas, anonymous shoppers have "
    "customer_id 0, event names view/add_to_cart, extra app_version column.",
    _EV_HEAD + [
        ("event_ts", pa.timestamp("us", tz="UTC"), T.TimestampType()),
        ("price_pesewas", pa.int64(), T.LongType()),
    ] + _EV_TAIL + [
        ("app_version", pa.string(), T.StringType()),
    ],
)

# -------------------------------------------------------------------- orders
def _order_cols(customer: tuple[pa.DataType, T.DataType]):
    return [
        ("order_id", pa.string(), T.StringType()),
        ("line_no", pa.int32(), T.IntegerType()),
        ("customer_id", customer[0], customer[1]),
        ("product_id", pa.int32(), T.IntegerType()),
        ("quantity", pa.int32(), T.IntegerType()),
        ("unit_price_ghs", pa.decimal128(12, 2), T.DecimalType(12, 2)),
        ("discount_ghs", pa.decimal128(12, 2), T.DecimalType(12, 2)),
        ("promo_code", pa.string(), T.StringType()),
        ("order_ts", pa.timestamp("us"), T.TimestampNTZType()),
        ("channel", pa.string(), T.StringType()),
        ("city", pa.string(), T.StringType()),
        ("status", pa.string(), T.StringType()),
        ("exported_at", pa.timestamp("us"), T.TimestampNTZType()),
    ]


ORDERS_LEGACY = _contract(
    "orders", "legacy",
    "Order-system exports up to 2025-07-02: numeric customer_id.",
    _order_cols((pa.int64(), T.LongType())),
)

ORDERS_PLATFORM = _contract(
    "orders", "platform",
    "Order-system exports from 2025-08-02: customer_id as text 'C' + 7 digits.",
    _order_cols((pa.string(), T.StringType())),
)

CONTRACTS: dict[str, list[Contract]] = {
    "clickstream": [CLICKSTREAM_LEGACY, CLICKSTREAM_PLATFORM],
    "orders": [ORDERS_LEGACY, ORDERS_PLATFORM],
}

# ----------------------------------------------------------- reference files
PRODUCTS = T.StructType([
    T.StructField("product_id", T.IntegerType(), False),
    T.StructField("product_name", T.StringType(), True),
    T.StructField("category", T.StringType(), True),
    T.StructField("subcategory", T.StringType(), True),
    T.StructField("brand", T.StringType(), True),
    T.StructField("list_price_ghs", T.DecimalType(12, 2), True),
    T.StructField("launched_on", T.DateType(), True),
])
PRODUCTS_ARROW = pa.schema([
    pa.field("product_id", pa.int32()),
    pa.field("product_name", pa.string()),
    pa.field("category", pa.string()),
    pa.field("subcategory", pa.string()),
    pa.field("brand", pa.string()),
    pa.field("list_price_ghs", pa.decimal128(12, 2)),
    pa.field("launched_on", pa.date32()),
])

# CSVs are read as text and cast explicitly, so a malformed value becomes a
# counted, explained rejection instead of a silent NULL.
PROMOTIONS_CSV = T.StructType([
    T.StructField(n, T.StringType(), True) for n in (
        "promo_code", "promo_name", "category", "hero_product_id",
        "discount_pct", "starts_at_local", "ends_at_local")
])
CORRECTIONS_CSV = T.StructType([
    T.StructField(n, T.StringType(), True) for n in (
        "order_id", "line_no", "correct_discount_ghs", "reason", "raised_on")
])
