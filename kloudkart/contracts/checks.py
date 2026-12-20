# Validates the reference files: the CSV header must match exactly and the products footer must match its schema.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pathlib import Path  # typed filesystem paths

import pyarrow as pa  # Arrow schema type
import pyarrow.parquet as pq  # reads a Parquet schema

from .records import SchemaContractViolation  # raised on a mismatch
from .schema_diff import _diff  # describes schema differences


def check_csv_header(path: Path, expected: list[str]) -> None:  # reference CSVs: the header must be exactly what the readers expect
    """Checks a reference CSV's first line equals the expected column list, else raises SchemaContractViolation."""
    with open(path, encoding="utf-8") as f:  # open the CSV as text
        header = f.readline().rstrip("\r\n").split(",")  # first line as a list of column names
    if header != expected:  # any difference is a violation
        raise SchemaContractViolation(  # stop before anything is written
            f"{path}: header {header} does not match the expected {expected}. "  # show both headers
            "Nothing was written.")  # reassure that nothing changed


def check_parquet_schema(path: Path, expected: pa.Schema) -> None:  # a Parquet file must match the expected schema
    """Checks a Parquet file's footer schema equals the expected one, else raises listing every difference."""
    found = pq.read_schema(path)  # schema from the footer
    diff = _diff(found, expected)  # differences against the expectation
    if diff:  # any difference is a violation
        raise SchemaContractViolation(f"{path}: " + "; ".join(diff))  # name the file and every difference
