# Renders the markdown tables of a stage report (per-phase totals and the slowest stages).
from __future__ import annotations  # lets annotations be evaluated lazily

from .api import mb  # megabyte formatter


def phase_lines(app, app_id, label, total_s, phases) -> list:  # heading plus the per-phase table
    """Returns markdown lines: a heading plus a table of per-phase stages, tasks, seconds, data and spill."""
    lines = [f"### {app['name']} `{app_id}` ({label}): {total_s:,.0f} s wall clock", "",  # heading with the wall-clock time
             "Per phase (stage seconds overlap when stages run in parallel):", "",  # one-line explanation
             "| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |",  # header
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]  # column alignment row
    for name, p in phases.items():  # one table row per phase
        lines.append(f"| {name} | {p['stages']:.0f} | {p['tasks']:.0f} | {p['seconds']:,.0f} | "  # name, counts, seconds
                     f"{mb(p['input_bytes'])} | {mb(p['shuffle_write_bytes'])} | "  # input and shuffle write
                     f"{mb(p['shuffle_read_bytes'])} | {mb(p['spill_memory_bytes'])} | "  # shuffle read and memory spill
                     f"{mb(p['spill_disk_bytes'])} |")  # disk spill closes the row
    return lines  # the phase section


def slowest_lines(rows, top) -> list:  # the table of the slowest stages
    """Returns markdown lines for a table of the top slowest stages with their data, skew and busy-core figures."""
    lines = ["", f"Slowest {top} stages:", "",  # blank line, title, blank line
             "| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |",  # header
             "|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|"]  # column alignment row
    for r in sorted(rows, key=lambda row: -(row["seconds"] or 0))[:top]:  # longest stages first
        sk = f"{r['skew_max_over_median']:.1f}" if r["skew_max_over_median"] else "-"  # skew ratio or a dash
        busy = f"{r['cores_busy']:.2f}" if r["cores_busy"] else "-"  # core utilisation or a dash
        lines.append(f"| {r['stage']} | {r['phase']} | {r['name']} | {r['tasks']} | "  # stage identity and task count
                     f"{(r['seconds'] or 0):,.0f} | {mb(r['input_bytes'])} | "  # seconds and input
                     f"{mb(r['shuffle_write_bytes'])} | {mb(r['shuffle_read_bytes'])} | "  # shuffle volumes
                     f"{mb(r['spill_disk_bytes'])} | {r['task_p50_ms']} / {r['task_max_ms']} | {sk} | {busy} |")  # spill, tasks, skew
    return lines  # the slowest-stages section
