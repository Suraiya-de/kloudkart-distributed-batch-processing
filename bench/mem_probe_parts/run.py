# The probe itself: parse options, run the command, sample memory while it runs and record the outcome.
from __future__ import annotations  # lets annotations be evaluated lazily

import argparse  # command-line parsing
import subprocess  # starts the command being measured
import time  # wall-clock timing
from pathlib import Path  # type of the --out option

from .cgroup import _events  # OOM-kill counter reader
from .record import build_record, save_and_report  # result record and its output
from .sampler import Sampler  # background memory sampler


def main() -> int:  # runs the probe and returns the child's exit code
    """Runs a command while sampling its memory, saves the result record, and returns the command's exit code."""
    ap = argparse.ArgumentParser()  # parser for the probe's own options
    ap.add_argument("--label", required=True)  # name stored in the result
    ap.add_argument("--out", required=True, type=Path)  # JSON-lines file the result is appended to
    ap.add_argument("cmd", nargs=argparse.REMAINDER)  # the command to run, after "--"
    ns = ap.parse_args()  # parse sys.argv
    cmd = ns.cmd[1:] if ns.cmd and ns.cmd[0] == "--" else ns.cmd  # drop the "--" separator

    oom_before = _events().get("oom_kill", 0)  # OOM kills seen before the run, to detect new ones
    t0 = time.time()  # start of the measured run
    child = subprocess.Popen(cmd)  # start the command; its stdout/stderr pass through
    sampler = Sampler(child, t0)  # watcher for the child's memory
    sampler.start()  # begin sampling
    code = child.wait()  # wait for the command to finish
    sampler.finish()  # stop sampling
    secs = time.time() - t0  # total wall seconds
    rec = build_record(ns, cmd, code, secs, sampler, oom_before)  # assemble the result
    save_and_report(ns, rec)  # append it to the file and print the summary
    return rec["exit_code"]  # propagate the child's exit code
