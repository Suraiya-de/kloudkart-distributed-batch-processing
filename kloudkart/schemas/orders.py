# Contract versions for the order-line export: legacy numeric customer ids and platform text ids.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

import pyarrow as pa  # Arrow types for footer checks
from pyspark.sql import types as T  # Spark types for reading

from .contract import _contract  # builds a Contract from a column list


# -------------------------------------------------------------------- orders
def _order_cols(customer: tuple[pa.DataType, T.DataType]):  # order columns; only customer_id differs by version
    """Returns the order-line column list, where only the customer_id type is supplied by the caller per version."""
    return [  # the shared column list
        ("order_id", pa.string(), T.StringType()),  # order identifier
        ("line_no", pa.int32(), T.IntegerType()),  # line number within the order
        ("customer_id", customer[0], customer[1]),  # the one column whose type differs by version
        ("product_id", pa.int32(), T.IntegerType()),  # product bought
        ("quantity", pa.int32(), T.IntegerType()),  # units bought
        ("unit_price_ghs", pa.decimal128(12, 2), T.DecimalType(12, 2)),  # price per unit
        ("discount_ghs", pa.decimal128(12, 2), T.DecimalType(12, 2)),  # discount on the line
        ("promo_code", pa.string(), T.StringType()),  # promotion applied
        ("order_ts", pa.timestamp("us"), T.TimestampNTZType()),  # when the order was placed
        ("channel", pa.string(), T.StringType()),  # app, web and so on
        ("city", pa.string(), T.StringType()),  # delivery city
        ("status", pa.string(), T.StringType()),  # order status
        ("exported_at", pa.timestamp("us"), T.TimestampNTZType()),  # when the row was exported
    ]  # end of the column list


ORDERS_LEGACY = _contract(  # layout of the exports before the platform move
    "orders", "legacy",  # source and version
    "Order-system exports up to 2025-07-02: numeric customer_id.",  # description
    _order_cols((pa.int64(), T.LongType())),  # numeric customer ids
)  # end of the legacy contract

ORDERS_PLATFORM = _contract(  # layout of the exports after the platform move
    "orders", "platform",  # source and version
    "Order-system exports from 2025-08-02: customer_id as text 'C' + 7 digits.",  # description
    _order_cols((pa.string(), T.StringType())),  # text customer ids
)  # end of the platform contract
