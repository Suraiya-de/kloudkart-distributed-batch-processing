"""Shared command-line handling for the batch jobs."""

from __future__ import annotations

import argparse
import re
import sys

from . import config as C
from .runtime import RunContext
from .spark import PROFILES, build_session, parse_overrides
from .tables import ensure_tables


def parser(description: str) -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=description)
    ap.add_argument("--profile", default="tuned", choices=sorted(PROFILES),
                    help="Spark tuning profile (kloudkart/spark.py); default: tuned")
    ap.add_argument("--conf", action="append", metavar="KEY=VALUE",
                    help="extra Spark setting for this run, e.g. for a tuning experiment")
    return ap


def month_arg(value: str) -> str:
    """A month inside the exported history, as YYYY-MM (anything else is a typo)."""
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", value):
        raise argparse.ArgumentTypeError(f"expected YYYY-MM, got {value!r}")
    first, last = C.HISTORY_START.strftime("%Y-%m"), C.HISTORY_END.strftime("%Y-%m")
    if not first <= value <= last:
        raise argparse.ArgumentTypeError(
            f"{value} is outside the exported history ({first} to {last})")
    return value


def start(job: str, ns: argparse.Namespace, take_lock: bool = True,
          min_free_to_start_gb: float | None = None):
    """Build the session, make sure the tables exist, open the run context."""
    settings = C.load_settings()
    spark = build_session(f"kk-{job}", ns.profile, parse_overrides(ns.conf))
    ensure_tables(spark, settings)
    ctx = RunContext(spark, settings, job=job, args=vars(ns), profile=ns.profile,
                     take_lock=take_lock, min_free_to_start_gb=min_free_to_start_gb)
    return spark, settings, ctx


def exit_code(fn) -> None:
    """Run main(); any exception exits non-zero so schedulers see the failure."""
    try:
        sys.exit(fn())
    except SystemExit:
        raise
    except Exception as exc:  # already logged with traceback by RunContext
        print(f"\nFAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        sys.exit(1)
