# Runs every maintenance step on one table (staging drop, compaction, snapshot expiry, orphan removal) and measures it.
import datetime as dt  # time arithmetic for the retention cut-offs

from .compaction import compact  # data file and manifest compaction
from .orphans import remove_orphans  # orphan file removal
from .staging import drop_published_staging  # staging branch clean-up
from .stats import table_stats  # before/after measurements


def maintain_table(spark, s, ctx, ns, name: str, t: str, now: dt.datetime) -> dict:  # returns the step results for the report
    """Runs staging drop, compaction, snapshot expiry and orphan removal on one table; returns measured results."""
    steps = {"before": table_stats(spark, t)}  # measures the table before touching it
    with ctx.phase(f"{name}"):  # times this table as a named phase of the run
        # Before compaction, while main's history still links back to it.
        steps["staging_branch"] = drop_published_staging(spark, t, s.table("runs"))  # drops the staging ref if published
        if not ns.skip_compaction:  # compaction can be skipped from the command line
            compact(spark, t, steps)  # rewrites small files and manifests
        older = now - dt.timedelta(days=ns.retain_days)  # snapshots older than this may be expired
        # Expire old snapshots, always keeping the last N and every tagged one.
        r = spark.sql(f"""CALL lake.system.expire_snapshots(
                        table => '{t}', older_than => TIMESTAMP '{older:%Y-%m-%d %H:%M:%S}',
                        retain_last => {ns.retain_last})""").first()  # the procedure's one-row result
        steps["expire_snapshots"] = r.asDict()  # keeps the result for the evidence file
        orphan_before = now - dt.timedelta(hours=ns.orphan_age_hours)  # only files older than this count as orphans
        steps["remove_orphan_files"] = {  # records how many orphans went
            "files_removed": remove_orphans(spark, t, orphan_before)}  # deletes them and counts
        steps["after"] = table_stats(spark, t)  # measures the table after all steps
    return steps  # the results for this table
