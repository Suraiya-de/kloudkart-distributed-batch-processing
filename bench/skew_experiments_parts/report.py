# Writes the experiment's JSON and markdown result files.
import datetime as dt  # timestamp of the run
import json  # raw results as JSON
import os  # creates the output folder

from .settings import OUT  # output folder


def write_report(app_id, since, total, hot, results) -> None:  # saves results to evidence/skew
    """Writes the experiment's results as a JSON file and a markdown table file in the evidence folder."""
    os.makedirs(OUT, exist_ok=True)  # make sure the output folder exists
    meta = {"app_id": app_id, "sample_since": str(since.date()), "events": total,  # run identity and sample size
            "hot_product": hot["product_id"], "hot_share": round(hot["count"] / total, 4),  # the hottest product and its share
            "taken_at": dt.datetime.now(dt.UTC).isoformat(timespec="seconds")}  # UTC timestamp
    with open(f"{OUT}/skew_experiments.json", "w") as f:  # the raw results file
        json.dump({"meta": meta, "results": results}, f, indent=2)  # metadata plus every variant
    with open(f"{OUT}/skew_experiments.md", "w") as f:  # the markdown table file
        f.write(f"Sample: {total:,} curated events since {since:%Y-%m-%d}; product "  # sentence: sample size and start
                f"{hot['product_id']} carries {hot['count'] / total:.1%} of them. "  # the hot product's share
                f"App `{app_id}`.\n\n")  # the application id, then a blank line
        f.write("| variant | s | join/slowest stage | tasks | task p50 ms | task max ms | max/p50 "  # table header, first half
                "| shuffle read p50 MB | shuffle read max MB | spill disk MB |\n")  # table header, second half
        f.write("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")  # column alignment row
        for r in results:  # one table row per variant
            f.write(f"| {r['variant']} | {r['seconds']} | {r['stage']} | {r['tasks']} | "  # variant, seconds, stage, tasks
                    f"{r['task_p50_ms']:.0f} | {r['task_max_ms']:.0f} | "  # task time median and max
                    f"{r['skew_max_over_p50']} | {r['shuffle_read_p50_mb']} | "  # skew ratio and median shuffle read
                    f"{r['shuffle_read_max_mb']} | {r['spill_disk_mb']} |\n")  # max shuffle read and spill
