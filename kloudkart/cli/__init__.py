# Shared command-line handling for the batch jobs: re-exports the parser, month check, start and exit helpers.
from .arguments import month_arg, parser  # argparse builder and month validator
from .exit import exit_code  # exit-code wrapper for main()
from .start import start  # session and run-context opener
