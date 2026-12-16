# The experiment: measure the raw exports, then every layout variant, and write the comparison.
import os  # creates the output folder

from kloudkart import config as C  # settings loader
from kloudkart.spark import build_session  # Spark session factory

from .args import parse_only  # the --only option
from .measure import measure  # query timing
from .raw_baseline import raw_baseline  # raw exports baseline
from .results import markdown_lines, merge_batch, write_markdown  # result files
from .sample import load_sample  # sample, window and promotion
from .settings import NS, OUT, REPEATS, VARIANTS  # constants
from .variant_tables import run_variants  # per-variant tables


def main() -> int:  # runs the experiment and returns the exit code
    """Runs the layout experiment: measures raw exports and each variant, drops tables, writes results, returns 0."""
    only = parse_only()  # selected variants, or None for all
    s = C.load_settings()  # environment settings
    spark = build_session("kk-layout-experiments", "tuned")  # tuned Spark session
    app_id = spark.sparkContext.applicationId  # id used to query the UI API
    os.makedirs(OUT, exist_ok=True)  # make sure the output folder exists
    first_month, end, sample, q90, promo = load_sample(spark, s)  # the data and the query parameters
    report = {"sample_from": str(first_month), "sample_to": str(end), "q90_from": str(q90),  # what was sampled
              "promo": {k: str(promo[k]) for k in ("promo_code", "category", "starts_at",  # the promotion used by promo_2h
                                                    "ends_at")},  # (continued)
              "repeats": REPEATS, "variants": {}}  # timed runs per query, and the (still empty) results

    # Baseline: the raw exports as they arrived (explicit schema, no inference).
    # Platform files from the sample's arrival folders on (a reader of the raw
    # exports can at least prune by arrival folder).
    files, paths, raw = raw_baseline(spark, s, first_month)  # raw files and a data frame over them
    if only is None or "raw_exports" in only:  # the baseline is selected
        report["variants"]["raw_exports"] = {  # store its figures
            "description": "raw platform exports as delivered (micro-batches, snappy)",  # what it is
            "shape": {"data_files": len(paths), "bytes": sum(f.size_bytes for f in files)},  # file count and bytes
            "queries": measure(spark, app_id, "raw_exports", raw, q90, promo)}  # query figures

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NS}")  # namespace for the variant tables
    try:  # always clean up the throw-away tables
        run_variants(spark, s, app_id, only, report, sample, q90, promo)  # create, fill, measure and drop each variant
    finally:  # cleanup
        for name in VARIANTS:  # every variant table that might exist
            spark.sql(f"DROP TABLE IF EXISTS {NS}.{name} PURGE")  # drop it with its files
        spark.sql(f"DROP NAMESPACE IF EXISTS {NS}")  # and the namespace

    report = merge_batch(report, only)  # merge with earlier batches and write the JSON
    write_markdown(markdown_lines(report))  # write and print the markdown table
    return 0  # success
