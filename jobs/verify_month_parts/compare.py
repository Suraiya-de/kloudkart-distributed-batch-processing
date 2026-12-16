# Compares every checked table before and after the reprocess and fills the report; returns whether all are identical.
from .checks import CHECKS  # tables and their month columns
from .readers import _other_month_files, _rows  # row and file readers


def main_snapshots(spark, tables: dict) -> dict:  # snapshot id that main points at, per table
    """Returns the snapshot id that the main branch points at for each table in the dict."""
    return {k: spark.sql(f"SELECT snapshot_id FROM {t}.refs WHERE name = 'main'").first()[0]  # reads the refs metadata
            for k, t in tables.items()}  # for every checked table


def compare_all(spark, tables: dict, ref: dict, new: dict, month: str, report: dict) -> bool:  # True when nothing differs
    """Compares each table's rows before and after the reprocess, fills the report and returns True if all match."""
    ok = True  # stays True until a difference is found
    for k, col in CHECKS.items():  # each table in turn
        a = _rows(spark, tables[k], ref[k], col, month)  # reference rows (the full rebuild)
        b = _rows(spark, tables[k], new[k], col, month)  # rows after the month reprocess
        only_ref, only_new = a.exceptAll(b).count(), b.exceptAll(a).count()  # rows present on one side only
        entry = {"rows_reference": a.count(), "rows_reprocessed": b.count(),  # row counts on each side
                 "rows_only_in_reference": only_ref, "rows_only_in_reprocessed": only_new}  # and the differences
        if col and k in ("events", "order_lines"):  # the big tables also get a file-identity check
            before = _other_month_files(spark, tables[k], ref[k], col, month)  # other months' files before
            after = _other_month_files(spark, tables[k], new[k], col, month)  # and after
            entry["other_month_files_reference"] = len(before)  # how many files that is
            entry["other_month_files_identical"] = before == after  # were they left untouched?
            ok &= before == after  # a rewritten file counts as a difference
        ok &= only_ref == 0 and only_new == 0  # any differing row is a difference
        report["tables"][k] = entry  # keeps this table's results
        print(f"  {k:20s} {entry}")  # shows them to the operator
    return ok  # overall verdict
