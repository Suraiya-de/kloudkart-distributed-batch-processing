"""Prove that reprocessing one month equals the full rebuild, and touches
nothing else.

    make verify-month M=2026-02

1. Remembers the currently published snapshot of each table (the reference,
   normally the output of a full rebuild).
2. Runs the normal single-month reprocess for M (timed like any run).
3. Compares, column by column, M's rows before and after (everything except
   the run-lineage columns ingest_run_id and corrected_in_run), and the whole promotion table.
4. Checks that every data file of every other month is the very same file
   as before: the other months were not rewritten, not merely equal.

Writes evidence/verify/<env>/<month>.json. Exits non-zero on any difference.
"""

import json
import sys

sys.path.insert(0, "/home/jovyan/work")

from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from kloudkart import cli, pipeline  # noqa: E402
from kloudkart import transform as X  # noqa: E402

CHECKS = {   # table -> timestamp column that scopes a month (None = whole table)
    "events": "event_ts",
    "order_lines": "order_ts",
    "hourly_activity": "hour_start",
    "daily_category_activity": "activity_date",
    "promo_performance": None,
    "promo_baseline_days": None,
    "finance_corrections": None,
}


def _rows(spark, table: str, snapshot: int, col: str | None, month: str) -> DataFrame:
    # Run lineage (which run wrote / corrected a row) differs by design; the
    # data must not.
    df = spark.read.option("versionAsOf", snapshot).table(table) \
              .drop("ingest_run_id", "corrected_in_run")
    if col:
        start, end = X.month_bounds(month)
        df = df.filter((F.col(col) >= F.lit(start)) & (F.col(col) < F.lit(end)))
    return df


def _other_month_files(spark, table: str, snapshot: int, col: str, month: str) -> set[str]:
    start, end = X.month_bounds(month)
    files = spark.sql(f"SELECT * FROM {table}.files VERSION AS OF {snapshot}")
    # lower/upper bounds of the time column tell which month a file holds
    bounds = files.select("file_path", F.col("readable_metrics")[col]["lower_bound"].alias("lo"))
    return {r[0] for r in bounds.filter((F.col("lo") < F.lit(start)) | (F.col("lo") >= F.lit(end)))
            .collect()}


def main() -> int:
    ap = cli.parser(__doc__.splitlines()[0])
    ap.add_argument("--month", required=True, type=cli.month_arg)
    ns = ap.parse_args()
    spark, s, ctx = cli.start("reprocess_month", ns)
    tables = {k: s.table(k) for k in CHECKS}
    ref = {k: spark.sql(f"SELECT snapshot_id FROM {t}.refs WHERE name = 'main'").first()[0]
           for k, t in tables.items()}

    with ctx:
        pipeline.run(spark, ctx, scope=ns.month)
    run_seconds = round(sum(p["seconds"] for p in ctx.phases), 1)

    new = {k: spark.sql(f"SELECT snapshot_id FROM {t}.refs WHERE name = 'main'").first()[0]
           for k, t in tables.items()}
    report = {"month": ns.month, "run_id": ctx.run_id, "reprocess_seconds": run_seconds,
              "reference_snapshots": ref, "new_snapshots": new, "tables": {}}
    ok = True
    for k, col in CHECKS.items():
        a = _rows(spark, tables[k], ref[k], col, ns.month)
        b = _rows(spark, tables[k], new[k], col, ns.month)
        only_ref, only_new = a.exceptAll(b).count(), b.exceptAll(a).count()
        entry = {"rows_reference": a.count(), "rows_reprocessed": b.count(),
                 "rows_only_in_reference": only_ref, "rows_only_in_reprocessed": only_new}
        if col and k in ("events", "order_lines"):
            before = _other_month_files(spark, tables[k], ref[k], col, ns.month)
            after = _other_month_files(spark, tables[k], new[k], col, ns.month)
            entry["other_month_files_reference"] = len(before)
            entry["other_month_files_identical"] = before == after
            ok &= before == after
        ok &= only_ref == 0 and only_new == 0
        report["tables"][k] = entry
        print(f"  {k:20s} {entry}")
    report["identical_to_full_rebuild"] = ok
    out = s.evidence_dir / "verify" / s.env
    out.mkdir(parents=True, exist_ok=True)
    (out / f"{ns.month}.json").write_text(json.dumps(report, indent=2, default=str))
    print(f"\nmonth {ns.month}: {'IDENTICAL to full rebuild' if ok else 'DIFFERENT'} "
          f"(reprocess took {run_seconds}s) -> {out / (ns.month + '.json')}")
    return 0 if ok else 1


if __name__ == "__main__":
    cli.exit_code(main)
