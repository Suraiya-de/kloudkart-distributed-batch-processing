# Row builders shared by the cleaning-rule tests: a parquet writer, one event and one order line.

import datetime as dt  # builds the default export timestamp
from decimal import Decimal  # exact money amounts for the default order

import pyarrow as pa  # arrow tables carry the schema the contracts describe
import pyarrow.parquet as pq  # writes the arrow table to a parquet file


def _write(tmp_path, folder, contract, rows):  # writes rows as one parquet file under tmp_path/folder
    """Writes rows to a Parquet file under tmp_path using a contract's schema and returns the file path in a list."""
    d = tmp_path / folder  # the arrival folder for this file
    d.mkdir(parents=True)  # creates the folder and any missing parents
    t = pa.Table.from_pylist(rows, schema=contract.arrow)  # builds the table using the contract's arrow schema
    pq.write_table(t, d / "part-00000.parquet")  # saves the table as the single part file
    return [str(d / "part-00000.parquet")]  # returns the file path in a list, as the readers expect


def _ev(**kw):  # one clickstream event with sensible defaults, overridable by keyword
    """Returns a default clickstream event row as a dictionary, with any given fields overridden."""
    base = {"event_id": "E1", "session_id": "S1", "customer_id": None, "product_id": 10001,  # default id fields
                "event_type": "page_view", "device": "android", "city": "Accra", "referrer": "direct",  # default descriptive fields
                "order_id": None}  # an event with no order attached
    base.update(kw)  # applies the caller's overrides
    return base  # returns the finished event dictionary


def _order(**kw):  # one order line with sensible defaults, overridable by keyword
    """Returns a default order-line row as a dictionary, with any given fields overridden."""
    base = {"order_id": "KK-1", "line_no": 1, "customer_id": 7, "product_id": 10001, "quantity": 1,  # default keys and quantity
                "unit_price_ghs": Decimal("100.00"), "discount_ghs": Decimal("0.00"), "promo_code": None,  # default money fields
                "channel": "app", "city": "Accra", "status": "delivered",  # default channel, city and status
                "exported_at": dt.datetime(2026, 6, 2, 2, 15)}  # default export timestamp
    base.update(kw)  # applies the caller's overrides
    return base  # returns the finished order dictionary
