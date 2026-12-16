# Drops the write-audit-publish staging branch when everything on it is already published (keeps unpublished evidence).
from kloudkart.config import STAGING_BRANCH  # name of the staging branch


# A build writes to staging then fast-forwards main; the leftover ref pins old files after compaction, so drop it once published.
def drop_published_staging(spark, table: str, runs_table: str) -> str:  # returns what was done, for the report
    """Drops the staging branch if its snapshot is already published, and returns a text saying what happened."""
    refs = {r["name"]: r["snapshot_id"]  # branch/tag name -> snapshot id
            for r in spark.sql(f"SELECT name, snapshot_id FROM {table}.refs").collect()}  # read from the refs metadata table
    if STAGING_BRANCH not in refs:  # no staging branch exists
        return "absent"  # nothing to drop
    staged = refs[STAGING_BRANCH]  # the snapshot staging points at
    published = spark.sql(  # is that snapshot in main's history?
        f"SELECT 1 FROM {table}.history WHERE is_current_ancestor "  # history rows on main's lineage
        f"AND snapshot_id = {staged}").count() > 0  # true when the staged snapshot is one of them
    if not published:  # main's history may have been cut short by expiry
        # Expiry can cut main's history short; fall back to the run log: the
        # snapshot was published if the run that committed it succeeded.
        published = spark.sql(f"""
            SELECT 1 FROM {table}.snapshots s JOIN {runs_table} r
              ON r.ingest_run_id = s.summary['kk.run_id']
            WHERE s.snapshot_id = {staged} AND r.status = 'succeeded'""").count() > 0  # true if the committing run succeeded
    if not published:  # an unpublished (failed or rejected) build
        return "kept: holds unpublished snapshot"  # keep it: it is the evidence for the post-mortem
    spark.sql(f"ALTER TABLE {table} DROP BRANCH {STAGING_BRANCH}")  # removes the now-redundant ref
    return "dropped: already published"  # reported in the evidence JSON
