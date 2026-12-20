# Compares a file's Arrow schema with the accepted contracts and describes every difference in words.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

import pyarrow as pa  # Arrow schema and type classes

from ..schemas import CONTRACTS, Contract  # accepted contract versions


def _fields(schema: pa.Schema) -> dict[str, pa.DataType]:  # column name -> Arrow type
    """Returns a dictionary mapping each column name of an Arrow schema to its data type."""
    return {f.name: f.type for f in schema}  # one entry per column


def _diff(found: pa.Schema, want: pa.Schema) -> list[str]:  # human-readable list of differences between two schemas
    """Compares two schemas and returns plain-English messages for missing, mistyped and unexpected columns."""
    f, w = _fields(found), _fields(want)  # columns of the file and of the contract
    out = []  # collected difference messages
    for name in w:  # every column the contract expects
        if name not in f:  # the file lacks it
            out.append(f"missing column '{name}' (expected {w[name]})")  # report the missing column
        elif not f[name].equals(w[name]):  # the file has it with another type
            out.append(f"column '{name}' is {f[name]}, expected {w[name]}")  # report the type clash
    for name in f:  # every column the file has
        if name not in w:  # the contract does not know it
            out.append(f"unexpected column '{name}' ({f[name]})")  # report the extra column
    return out  # empty when the schemas agree


def match_contract(source: str, schema: pa.Schema) -> tuple[Contract | None, list[str]]:  # contract satisfied, or closest diff
    """Finds the contract a schema satisfies exactly, or returns None with the diff of the closest contract."""
    # Matching is by column name and Arrow type, ignoring column order and nullability. An *extra* column is a
    # violation too: it can change the meaning of an old one (a currency or unit column), and a loud stop beats
    # silently wrong numbers. Accepting a new layout is a deliberate act: add a contract version in schemas.
    best: tuple[int, list[str]] | None = None  # fewest differences seen so far, with their messages
    for c in CONTRACTS[source]:  # try each accepted version of this source
        d = _diff(schema, c.arrow)  # differences against this version
        if not d:  # no differences: this is the contract
            return c, []  # matched exactly
        if best is None or len(d) < best[0]:  # closer than any earlier candidate
            best = (len(d), [f"closest contract {c.key}:"] + d)  # remember it for the error message
    return None, best[1] if best else ["no contracts defined"]  # no match: closest diff, or a note
