# Contract versions for the clickstream export: the legacy storefront and the new platform.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

import pyarrow as pa  # Arrow types for footer checks
from pyspark.sql import types as T  # Spark types for reading

from .contract import _contract  # builds a Contract from a column list

# --------------------------------------------------------------- clickstream
# Common columns, in the order the exporters write them.
_EV_HEAD = [  # columns every clickstream version starts with
    ("event_id", pa.string(), T.StringType()),  # unique event identifier
    ("session_id", pa.string(), T.StringType()),  # shopper session
    ("customer_id", pa.int64(), T.LongType()),  # shopper, NULL or 0 when anonymous
    ("product_id", pa.int32(), T.IntegerType()),  # product involved
    ("event_type", pa.string(), T.StringType()),  # what happened
]  # end of the head columns
_EV_TAIL = [  # columns both versions share after the timestamp and price
    ("device", pa.string(), T.StringType()),  # device type
    ("city", pa.string(), T.StringType()),  # shopper city
    ("referrer", pa.string(), T.StringType()),  # traffic source
    ("order_id", pa.string(), T.StringType()),  # order linked to a purchase event
]  # end of the tail columns

CLICKSTREAM_LEGACY = _contract(  # layout used before the platform move
    "clickstream", "legacy",  # source and version
    "Old storefront (to 2025-07-11). Folders year=/month= by month of arrival. "  # description, part 1
    "Naive local timestamps, prices in cedis as floating point, anonymous "  # description, part 2
    "shoppers have a NULL customer_id, event names page_view/cart_add.",  # description, part 3
    _EV_HEAD + [  # head columns, then the legacy timestamp and price
        ("event_ts", pa.timestamp("us"), T.TimestampNTZType()),  # naive local timestamp
        ("price_ghs", pa.float64(), T.DoubleType()),  # price in cedis, floating point
    ] + _EV_TAIL,  # shared tail columns
)  # end of the legacy contract

CLICKSTREAM_PLATFORM = _contract(  # layout used on the new platform
    "clickstream", "platform",  # source and version
    "New platform (from 2025-07-14). Folders ingest_date= by day of arrival. "  # description, part 1
    "UTC timestamps, prices in integer pesewas, anonymous shoppers have "  # description, part 2
    "customer_id 0, event names view/add_to_cart, extra app_version column.",  # description, part 3
    _EV_HEAD + [  # head columns, then the platform timestamp and price
        ("event_ts", pa.timestamp("us", tz="UTC"), T.TimestampType()),  # UTC timestamp
        ("price_pesewas", pa.int64(), T.LongType()),  # price in integer pesewas
    ] + _EV_TAIL + [  # shared tail columns, then the platform-only column
        ("app_version", pa.string(), T.StringType()),  # app version that sent the event
    ],  # end of the extra columns
)  # end of the platform contract
