# Merges a batch into earlier results and writes the JSON file and the markdown table.
import json  # raw results as JSON
import os  # file existence check

from .settings import OUT, VARIANTS  # output folder and variant order


def merge_batch(report, only):  # adds this batch to the earlier one when running in batches
    """Merges this batch into any earlier results file, orders the variants, writes the JSON and returns the report."""
    path = f"{OUT}/layout_experiments.json"  # the result file
    if only is not None and "raw_exports" not in only and os.path.exists(path):  # a later batch, and a file exists
        with open(path) as f:                     # add this batch to the batch before it
            earlier = json.load(f)  # the earlier results
        earlier["variants"].update(report["variants"])  # add or replace this batch's variants
        report = earlier  # the merged report is what gets written
    report["variants"] = {k: report["variants"][k] for k in ["raw_exports", *VARIANTS]  # fixed variant order
                          if k in report["variants"]}  # only the ones that were measured
    with open(path, "w") as f:  # write the JSON result
        json.dump(report, f, indent=2, default=str)  # indented, with non-JSON values as text
    return report  # the merged report, for the markdown table


def markdown_lines(report) -> list:  # the comparison table, one row per variant
    """Builds the markdown comparison table lines, one row per variant with size, write time and query figures."""
    lines = ["| variant | files | size MB | avg file MB | write s | "  # first half of the header row
             + " | ".join(f"{q}: s / MB in files read / files / M rows scanned" for q in ("adwoa_90d", "promo_2h", "full_scan"))  # query columns
             + " |", "|---" * 8 + "|"]  # end of the header row, then the alignment row
    for name, v in report["variants"].items():  # every measured variant
        sh, qs = v["shape"], v["queries"]  # its shape and query figures
        lines.append(  # add the variant's row
            f"| {name} | {sh['data_files']:,} | {sh['bytes'] / 1e6:,.0f} | "  # name, files and size
            f"{sh.get('avg_file_mb', round(sh['bytes'] / max(sh['data_files'], 1) / 1e6, 2))} | "  # average file size (computed if absent)
            f"{v.get('write_s', '-')} | "  # write time, or a dash for the baseline
            + " | ".join(f"{qs[q]['median_s']} / {qs[q]['bytes_in_files_read'] / 1e6:,.0f} / "  # per query: seconds and MB read
                         f"{qs[q]['files_read']} / {qs[q]['rows_out_of_scan'] / 1e6:,.1f}"  # files read and million rows scanned
                         for q in ("adwoa_90d", "promo_2h", "full_scan"))  # the three queries
            + " |")  # end of the row
    return lines  # table lines


def write_markdown(lines) -> None:  # saves and prints the table
    """Writes the markdown table lines to layout_experiments.md and prints them."""
    with open(f"{OUT}/layout_experiments.md", "w") as f:  # the markdown result file
        f.write("\n".join(lines) + "\n")  # one line per row
    print("\n".join(lines))  # echo the table
