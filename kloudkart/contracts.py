"""Source discovery and schema-contract enforcement.

Every Parquet file under the clickstream and orders folders is listed, its
footer is read (metadata only, a few KB per file, never the data), and its
schema is matched against the accepted contract versions in schemas.py.

* A file that matches exactly one contract is routed to the Spark reader for
  that version.
* A file that matches none stops the run with a message naming the file, the
  closest contract and every column that differs. This is the guard against a
  changed export being absorbed as NULLs or wrong units (incident drill 2).

Reading footers also yields each file's row count for free, which is the
starting figure of the reconciliation: every raw row is accounted for from
here to the curated tables.
"""

from __future__ import annotations

import os
import re
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .schemas import CONTRACTS, Contract

# Arrival partition encoded in the folder name, per contract version.
_ARRIVAL = {
    "clickstream": re.compile(r"/(?:ingest_date=(?P<day>\d{4}-\d{2}-\d{2})"
                              r"|year=(?P<y>\d{4})/month=(?P<m>\d{2}))/"),
    "orders": re.compile(r"/export_date=(?P<day>\d{4}-\d{2}-\d{2})/"),
}


class SchemaContractViolation(RuntimeError):
    """A raw export does not match any accepted contract. The run must stop."""


@dataclass(frozen=True)
class SourceFile:
    path: str
    source: str
    contract: str          # e.g. "clickstream/platform"
    num_rows: int
    size_bytes: int
    mtime: float
    partition: str         # "2025-11-03" (day) or "2025-03" (legacy month)


def _fields(schema: pa.Schema) -> dict[str, pa.DataType]:
    return {f.name: f.type for f in schema}


def _diff(found: pa.Schema, want: pa.Schema) -> list[str]:
    """Human-readable list of differences between two schemas."""
    f, w = _fields(found), _fields(want)
    out = []
    for name in w:
        if name not in f:
            out.append(f"missing column '{name}' (expected {w[name]})")
        elif not f[name].equals(w[name]):
            out.append(f"column '{name}' is {f[name]}, expected {w[name]}")
    for name in f:
        if name not in w:
            out.append(f"unexpected column '{name}' ({f[name]})")
    return out


def match_contract(source: str, schema: pa.Schema) -> tuple[Contract | None, list[str]]:
    """Return the contract the schema satisfies, or None and the closest diff.

    Matching is by column name and Arrow type, ignoring column order and
    nullability. An *extra* column is a violation too: a new column can change
    the meaning of an old one (a currency or unit column, say), and the brief
    prefers a loud stop to silently wrong numbers. Accepting a new layout is a
    deliberate act: add a contract version in schemas.py.
    """
    best: tuple[int, list[str]] | None = None
    for c in CONTRACTS[source]:
        d = _diff(schema, c.arrow)
        if not d:
            return c, []
        if best is None or len(d) < best[0]:
            best = (len(d), [f"closest contract {c.key}:"] + d)
    return None, best[1] if best else ["no contracts defined"]


def _partition_of(source: str, path: str) -> str:
    m = _ARRIVAL[source].search(path)
    if not m:
        raise SchemaContractViolation(
            f"{path}: file is not inside a recognised arrival folder "
            f"({_ARRIVAL[source].pattern}). Raw exports must keep the "
            "generator's folder layout.")
    return m.group("day") or f"{m.group('y')}-{m.group('m')}"


def _inspect(source: str, path: Path) -> tuple[SourceFile | None, str | None]:
    st = path.stat()
    try:
        meta = pq.read_metadata(path)
        schema = meta.schema.to_arrow_schema()
    except Exception as exc:  # unreadable or truncated file
        return None, f"{path}: cannot read Parquet footer ({exc})"
    contract, diff = match_contract(source, schema)
    if contract is None:
        return None, f"{path}:\n      " + "\n      ".join(diff)
    return SourceFile(
        path=str(path), source=source, contract=contract.key,
        num_rows=meta.num_rows, size_bytes=st.st_size, mtime=st.st_mtime,
        partition=_partition_of(source, str(path)),
    ), None


def discover(root: Path, source: str, threads: int = 16) -> list[SourceFile]:
    """List and validate every Parquet file of one source.

    Raises SchemaContractViolation listing *all* offending files (not just
    the first), so whoever is on call sees the whole extent of the change.
    """
    files = sorted(p for p in root.rglob("*") if p.is_file())
    non_parquet = [str(p) for p in files if p.suffix != ".parquet"]
    parquet = [p for p in files if p.suffix == ".parquet"]
    if not parquet:
        raise SchemaContractViolation(f"no Parquet files found under {root}")
    with ThreadPoolExecutor(max_workers=threads) as pool:
        results = list(pool.map(lambda p: _inspect(source, p), parquet))
    errors = [e for _, e in results if e]
    if non_parquet:
        errors += [f"{p}: unexpected non-Parquet file in a raw export folder"
                   for p in non_parquet]
    if errors:
        shown = "\n  - ".join(errors[:20])
        more = f"\n  ... and {len(errors) - 20} more" if len(errors) > 20 else ""
        raise SchemaContractViolation(
            f"{len(errors)} {source} file(s) under {root} do not match any accepted "
            f"schema contract. Nothing was written.\n  - {shown}{more}\n"
            "If the change is intended, add a contract version in "
            "kloudkart/schemas.py with the mapping to the curated columns, then "
            "re-run. See runbooks/recovery.md#schema-contract-violation.")
    return [r for r, _ in results if r]


def check_csv_header(path: Path, expected: list[str]) -> None:
    """Reference CSVs: the header must be exactly what the readers expect."""
    with open(path, encoding="utf-8") as f:
        header = f.readline().rstrip("\r\n").split(",")
    if header != expected:
        raise SchemaContractViolation(
            f"{path}: header {header} does not match the expected {expected}. "
            "Nothing was written.")


def check_parquet_schema(path: Path, expected: pa.Schema) -> None:
    found = pq.read_schema(path)
    diff = _diff(found, expected)
    if diff:
        raise SchemaContractViolation(f"{path}: " + "; ".join(diff))


def files_for(sources: list[SourceFile], contract: str) -> list[str]:
    return [s.path for s in sources if s.contract == contract]


def cpu_threads() -> int:
    return max(4, (os.cpu_count() or 4) * 2)
