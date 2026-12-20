# Runs a job's main() and turns any exception into a non-zero exit so schedulers see the failure.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

import sys  # exit codes and stderr


def exit_code(fn) -> None:  # run main(); any exception exits non-zero so schedulers see the failure
    """Runs a job's main function and exits with its code; any unexpected error prints FAILED and exits with 1."""
    try:  # guard the whole job
        sys.exit(fn())  # exit with whatever main() returns
    except SystemExit:  # a deliberate exit passes straight through
        raise  # keep its exit code
    except Exception as exc:  # noqa: BLE001 - already logged with traceback by RunContext
        print(f"\nFAILED: {type(exc).__name__}: {exc}", file=sys.stderr)  # one-line failure summary
        sys.exit(1)  # non-zero exit status
