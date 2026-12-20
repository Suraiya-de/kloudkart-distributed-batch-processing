# Lists every Parquet file of one source, validates each footer in parallel and reports all offenders at once.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from concurrent.futures import ThreadPoolExecutor  # footers are read concurrently
from pathlib import Path  # typed filesystem paths

from .footer import _inspect  # validates one file
from .records import SchemaContractViolation, SourceFile  # failure type and file record


def discover(root: Path, source: str, threads: int = 16) -> list[SourceFile]:  # list and validate every Parquet file of one source
    """Finds and validates every Parquet file of a source in parallel; returns records or raises listing offenders."""
    # Raises SchemaContractViolation listing *all* offending files (not just the first),
    # so whoever is on call sees the whole extent of the change.
    files = sorted(p for p in root.rglob("*") if p.is_file())  # every file under the source folder
    non_parquet = [str(p) for p in files if p.suffix != ".parquet"]  # files that should not be there
    parquet = [p for p in files if p.suffix == ".parquet"]  # the files to validate
    if not parquet:  # an empty source is an error
        raise SchemaContractViolation(f"no Parquet files found under {root}")  # stop with a clear message
    with ThreadPoolExecutor(max_workers=threads) as pool:  # reading footers is I/O bound
        results = list(pool.map(lambda p: _inspect(source, p), parquet))  # inspect every file
    errors = [e for _, e in results if e]  # problems found in footers
    if non_parquet:  # stray files count as problems too
        errors += [f"{p}: unexpected non-Parquet file in a raw export folder"  # one message per stray file
                   for p in non_parquet]  # over all stray files
    if errors:  # any problem stops the run
        shown = "\n  - ".join(errors[:20])  # first twenty problems
        more = f"\n  ... and {len(errors) - 20} more" if len(errors) > 20 else ""  # note how many were cut
        raise SchemaContractViolation(  # stop with the whole extent of the change
            f"{len(errors)} {source} file(s) under {root} do not match any accepted "  # count and location
            f"schema contract. Nothing was written.\n  - {shown}{more}\n"  # the listed problems
            "If the change is intended, add a contract version in "  # what to do about it
            "kloudkart/schemas/ with the mapping to the curated columns, then "  # where to add it
            "re-run. See runbooks/recovery.md#schema-contract-violation.")  # pointer to the runbook
    return [r for r, _ in results if r]  # the validated file records
