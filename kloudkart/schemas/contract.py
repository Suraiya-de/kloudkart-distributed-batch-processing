# The Contract record (one accepted physical layout of a raw export) and the helper that builds one.
# Both a Spark and an Arrow schema are kept: Spark returns NULL for a missing column, so footers are checked first.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from dataclasses import dataclass  # builds the immutable Contract record

import pyarrow as pa  # Arrow schema types, compared with Parquet footers
from pyspark.sql import types as T  # Spark schema types, used to read the files


@dataclass(frozen=True)  # immutable so contracts can be shared safely
class Contract:  # one accepted physical layout of a raw export
    source: str           # "clickstream" | "orders"
    version: str          # "legacy" | "platform"
    arrow: pa.Schema      # what the Parquet footer must say
    spark: T.StructType   # the explicit schema Spark reads it with
    description: str  # human-readable summary of this layout

    @property  # exposed as an attribute, not a call
    def key(self) -> str:  # identifier such as "orders/legacy"
        """Returns the contract's identifier, its source and version joined by a slash, such as orders/legacy."""
        return f"{self.source}/{self.version}"  # source and version joined by a slash


def _contract(source: str, version: str, description: str,  # identity and description of the contract
              cols: list[tuple[str, pa.DataType, T.DataType]]) -> Contract:  # (name, Arrow type, Spark type) columns
    """Builds a Contract from one list of (name, Arrow type, Spark type) columns, creating both schemas."""
    return Contract(  # build both schemas from one column list
        source=source,  # which export this describes
        version=version,  # which layout version
        description=description,  # explanation shown in diagnostics
        arrow=pa.schema([pa.field(n, a) for n, a, _ in cols]),  # Arrow form for footer comparison
        spark=T.StructType([T.StructField(n, s, True) for n, _, s in cols]),  # Spark form for reading
    )  # end of the Contract call
