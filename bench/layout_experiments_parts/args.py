# The optional --only option: run just some of the variants.
import sys  # reads the raw command line

from .settings import VARIANTS  # the known variant names


def parse_only():  # returns the set of requested variant names, or None for "everything"
    """Reads the optional --only list from the command line and returns the variant names as a set, or None for all."""
    only = None  # default: run everything
    if "--only" in sys.argv:  # the option was given
        only = set(sys.argv[sys.argv.index("--only") + 1].split(","))  # comma-separated list after the flag
        unknown = only - set(VARIANTS) - {"raw_exports"}  # names that are not variants
        if unknown:  # a typo in the list
            raise SystemExit(f"unknown variants: {sorted(unknown)}")  # stop with a clear message
    return only  # the selection
