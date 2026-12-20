# Explicit schemas and contracts for every source: re-exports contracts, the registry and reference schemas.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from .clickstream import (  # clickstream contract versions
    CLICKSTREAM_LEGACY,
    CLICKSTREAM_PLATFORM,
)
from .contract import Contract  # the contract record
from .orders import ORDERS_LEGACY, ORDERS_PLATFORM  # order contract versions
from .reference import (  # reference-file schemas
    CORRECTIONS_CSV,
    PRODUCTS,
    PRODUCTS_ARROW,
    PROMOTIONS_CSV,
)

CONTRACTS: dict[str, list[Contract]] = {  # accepted contract versions per source
    "clickstream": [CLICKSTREAM_LEGACY, CLICKSTREAM_PLATFORM],  # both clickstream layouts
    "orders": [ORDERS_LEGACY, ORDERS_PLATFORM],  # both order layouts
}  # end of the registry
