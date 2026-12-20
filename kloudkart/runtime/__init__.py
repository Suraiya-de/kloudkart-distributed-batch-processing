# The runtime package: run bookkeeping (RunContext), single-writer lock, phases, run log, disk guard; names re-exported.
from .context import RunContext  # the run context used by every job
from .disk import (  # disk guard rails
    GUARDED_PATHS,
    MIN_FREE_TO_START_GB,
    MIN_FREE_WHILE_RUNNING_GB,
    free_gb,
)
from .errors import (  # exception types
    DataQualityFailure,
    DiskSpaceGuard,
    PipelineLocked,
)
from .evidence import _git_sha  # short git commit id helper
from .runs_schema import _RUNS_SCHEMA  # schema of one audit.runs row
