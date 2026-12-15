# Source discovery and schema-contract enforcement: re-exports everything other modules use.
from .checks import check_csv_header, check_parquet_schema  # reference-file checks
from .discover import discover  # lists and validates a source's Parquet files
from .files import cpu_threads, files_for  # small helpers
from .footer import _inspect  # inspects one file's footer
from .partition import _ARRIVAL, _partition_of  # arrival-folder patterns and lookup
from .records import SchemaContractViolation, SourceFile  # failure type and file record
from .schema_diff import _diff, _fields, match_contract  # schema comparison helpers
