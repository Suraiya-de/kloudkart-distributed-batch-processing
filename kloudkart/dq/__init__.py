# Reconciliation and the data-quality gate: re-exports every name other modules use.
from ..runtime import DataQualityFailure  # re-exported so callers can write dq.DataQualityFailure
from .corrections import classify_corrections  # one outcome per Finance correction
from .ledger import record_source_files  # source-file ledger
from .ratio import _ratio  # safe ratio helper
from .raw_counts import record_reconciliation_counts  # raw side of the reconciliation
from .reconcile import reconcile_curated  # raw versus curated comparison
from .results_schema import _DQ_SCHEMA  # schema of the results table
from .run_checks import run_checks  # the quality gate
from .scope import _in_month  # month predicate

__all__ = ["DataQualityFailure"]  # the only name star-imports expose, as before
