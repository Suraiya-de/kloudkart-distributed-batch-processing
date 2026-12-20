# Inspects one Parquet file: reads only its footer, matches a contract and builds the SourceFile record.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pathlib import Path  # typed filesystem paths

import pyarrow.parquet as pq  # reads Parquet footers without the data

from .partition import _partition_of  # arrival partition from the folder name
from .records import SourceFile  # record describing a validated file
from .schema_diff import match_contract  # finds the matching contract


def _inspect(source: str, path: Path) -> tuple[SourceFile | None, str | None]:  # (record, None) or (None, problem text)
    """Reads one Parquet footer and returns (SourceFile, None) if it matches a contract, else (None, problem text)."""
    st = path.stat()  # file size and modification time
    try:  # footers can be unreadable
        meta = pq.read_metadata(path)  # footer only, a few KB
        schema = meta.schema.to_arrow_schema()  # the file's declared schema
    except Exception as exc:  # noqa: BLE001 - unreadable or truncated file
        return None, f"{path}: cannot read Parquet footer ({exc})"  # report the unreadable file
    contract, diff = match_contract(source, schema)  # which contract, if any, the schema satisfies
    if contract is None:  # no contract matches
        return None, f"{path}:\n      " + "\n      ".join(diff)  # report every differing column
    return SourceFile(  # a valid file: describe it
        path=str(path), source=source, contract=contract.key,  # identity and matched contract
        num_rows=meta.num_rows, size_bytes=st.st_size, mtime=st.st_mtime,  # row count and file facts
        partition=_partition_of(source, str(path)),  # arrival day or month
    ), None  # no problem to report
