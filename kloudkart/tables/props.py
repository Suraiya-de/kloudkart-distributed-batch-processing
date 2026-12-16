# Shared Iceberg table properties used by every curated table, and the helper that renders them as SQL text.
from __future__ import annotations  # annotations are not evaluated at import time

# Shared by every curated table. Rationale in ADR-002.
COMMON_PROPS = {  # property name -> value, applied to every table unless overridden
    "format-version": "2",  # Iceberg table format version 2 (needed for row-level operations)
    "write.parquet.compression-codec": "zstd",  # compress data files with zstd
    "write.parquet.compression-level": "3",  # a light zstd level: fast writes, still small files
    "write.target-file-size-bytes": str(128 * 1024 * 1024),  # aim for 128 MiB data files
    "write.distribution-mode": "hash",  # shuffle rows by partition (hash) before writing
    # Readers (Adwoa, Module 5B) prefer whole rewritten files to delete files.
    "write.delete.mode": "copy-on-write",  # deletes rewrite whole files
    "write.update.mode": "copy-on-write",  # updates rewrite whole files
    "write.merge.mode": "copy-on-write",  # merges rewrite whole files
    # Every write goes to the staging branch first and is published by a
    # fast-forward of main (write-audit-publish). See ADR-003 and the runbook.
    "write.wap.enabled": "true",  # allow writing to a branch (write-audit-publish)
    # Keep metadata files bounded; old snapshots are expired by maintenance.
    "write.metadata.delete-after-commit.enabled": "true",  # drop old metadata files after each commit
    "write.metadata.previous-versions-max": "100",  # keep at most 100 previous metadata files
    "write.metadata.metrics.default": "truncate(16)",  # column statistics truncated to 16 characters
    "history.expire.min-snapshots-to-keep": "10",  # snapshot expiry never goes below 10 snapshots
}  # end of the shared properties


def _props(extra: dict[str, str] | None = None) -> str:  # renders the properties (plus extras) as SQL
    """Renders the shared Iceberg table properties, plus any extras, as quoted key = value SQL text."""
    p = {**COMMON_PROPS, **(extra or {})}  # shared defaults, overridden or extended by the extras
    return ",\n  ".join(f"'{k}' = '{v}'" for k, v in p.items())  # one quoted 'key' = 'value' pair per line
