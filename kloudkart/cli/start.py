# Opens a job: builds the Spark session, makes sure the tables exist and starts the run context.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

import argparse  # type of the parsed arguments

from .. import config as C  # loads the environment settings
from ..runtime import RunContext  # run bookkeeping, lock and disk guard
from ..spark import build_session, parse_overrides  # session builder and --conf parser
from ..tables import ensure_tables  # creates missing tables


def start(job: str, ns: argparse.Namespace, take_lock: bool = True,  # job name, parsed args, lock choice
          min_free_to_start_gb: float | None = None):  # optional disk threshold to start
    """Opens a job: builds its Spark session, creates missing tables, starts the run context; returns all three."""
    # Build the session, make sure the tables exist, open the run context.
    settings = C.load_settings()  # read the environment settings now
    spark = build_session(f"kk-{job}", ns.profile, parse_overrides(ns.conf))  # session for this job and profile
    ensure_tables(spark, settings)  # create any missing tables
    ctx = RunContext(spark, settings, job=job, args=vars(ns), profile=ns.profile,  # open the run record
                     take_lock=take_lock, min_free_to_start_gb=min_free_to_start_gb)  # lock and disk options
    return spark, settings, ctx  # everything a job needs
