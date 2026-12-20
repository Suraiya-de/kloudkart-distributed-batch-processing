# The exception raised when a raw export breaks its contract, and the record describing one validated file.
# A raw export that matches no accepted contract stops the run (the guard against a changed export becoming NULLs).
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from dataclasses import dataclass  # builds the immutable SourceFile record


class SchemaContractViolation(RuntimeError):  # a raw export does not match any accepted contract; the run must stop
    pass  # no extra behaviour, the class only names the failure


@dataclass(frozen=True)  # immutable so file records can be shared safely
class SourceFile:  # one validated raw Parquet file
    path: str  # full path of the file
    source: str  # "clickstream" or "orders"
    contract: str          # e.g. "clickstream/platform"
    num_rows: int  # row count read from the Parquet footer
    size_bytes: int  # file size on disk
    mtime: float  # last-modified time of the file
    partition: str         # "2025-11-03" (day) or "2025-03" (legacy month)
