# Shared argparse pieces for the batch jobs: the common parser and the YYYY-MM month validator.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

import argparse  # command-line parsing
import re  # pattern check for the month format

from .. import config as C  # history window used to bound valid months
from ..spark import PROFILES  # profile names offered by --profile


def parser(description: str) -> argparse.ArgumentParser:  # builds the parser every job starts from
    """Builds the argparse parser every job starts from, with --profile (Spark tuning) and repeatable --conf options."""
    ap = argparse.ArgumentParser(description=description)  # parser carrying the job's description
    ap.add_argument("--profile", default="tuned", choices=sorted(PROFILES),  # which Spark tuning profile to use
                    help="Spark tuning profile (kloudkart/spark.py); default: tuned")  # text shown by --help
    ap.add_argument("--conf", action="append", metavar="KEY=VALUE",  # repeatable extra Spark setting
                    help="extra Spark setting for this run, e.g. for a tuning experiment")  # text shown by --help
    return ap  # parser ready for job-specific arguments


def month_arg(value: str) -> str:  # a month inside the exported history, as YYYY-MM (anything else is a typo)
    """Checks a YYYY-MM string is well formed and inside the exported history, returning it or raising an error."""
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", value):  # must look like YYYY-MM with a real month
        raise argparse.ArgumentTypeError(f"expected YYYY-MM, got {value!r}")  # reject malformed text
    first, last = C.HISTORY_START.strftime("%Y-%m"), C.HISTORY_END.strftime("%Y-%m")  # bounds of the history
    if not first <= value <= last:  # string comparison works because the format is fixed-width
        raise argparse.ArgumentTypeError(  # reject months outside the export
            f"{value} is outside the exported history ({first} to {last})")  # name the valid range
    return value  # accepted month
