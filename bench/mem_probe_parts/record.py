# Builds the one-line JSON result of a probe run, appends it to the output file and prints the summary line.
from __future__ import annotations  # lets annotations be evaluated lazily

import json  # the result is stored as a JSON line

from .cgroup import _events, _read  # cgroup readers


def build_record(ns, cmd, code, secs, sampler, oom_before) -> dict:  # collects everything measured into one dict
    """Builds one dict of the run's label, command, exit code, time, memory peaks, limits, OOM flag and timeline."""
    events = _events()  # cgroup event counters after the run
    return {  # the record that is appended to the results file
        "label": ns.label,  # name of this measurement
        "cmd": cmd,  # the command that was run
        "exit_code": 128 + (-code) if code < 0 else code,  # shell-style code: killed by signal N becomes 128+N
        "seconds": round(secs, 1),  # wall-clock seconds
        # memory.peak covers the container's whole life: exact for a fresh
        # `run --rm` container, not for the long-lived Spark container, so the
        # peak of memory.current sampled during this run is recorded as well.
        "cgroup_peak_bytes": int(_read("memory.peak") or 0),  # the kernel's own peak counter
        "cgroup_peak_sampled_bytes": max((c for _, _, c in sampler.samples if c), default=0),  # peak of the samples
        "child_peak_rss_bytes": sampler.peak_rss,  # peak resident size of the child tree
        "memory_limit_bytes": _read("memory.max"),  # the container's memory limit
        "cpu_limit": _read("cpu.max"),  # the container's CPU limit
        "oom_killed": events.get("oom_kill", 0) > oom_before,  # did the kernel's OOM killer fire during the run
        "timeline": sampler.samples[:: max(1, len(sampler.samples) // 120)],   # ~120 points for a chart
    }  # end of the record


def save_and_report(ns, rec) -> None:  # appends the record to the output file and prints a summary
    """Appends the record as one JSON line to the output file and prints a one-line memory summary."""
    ns.out.parent.mkdir(parents=True, exist_ok=True)  # make sure the output folder exists
    with ns.out.open("a") as f:  # append mode keeps earlier results
        f.write(json.dumps(rec) + "\n")  # one JSON object per line
    peak_rss = rec["child_peak_rss_bytes"]  # shorthand used in the summary line
    print(f"\n[mem_probe] {ns.label}: exit={rec['exit_code']} {rec['seconds']}s "  # label, exit code and duration
          f"cgroup peak={rec['cgroup_peak_bytes'] / 2**30:.2f} GiB "  # kernel peak in GiB
          f"(sampled in run {rec['cgroup_peak_sampled_bytes'] / 2**30:.2f} GiB) "  # sampled peak in GiB
          f"rss peak={peak_rss / 2**30:.2f} GiB oom_killed={rec['oom_killed']}", flush=True)  # child peak and OOM flag
