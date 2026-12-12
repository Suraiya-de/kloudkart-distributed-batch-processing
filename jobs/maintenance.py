"""Table maintenance: compaction, manifest rewrite, snapshot expiry, orphan clean-up.

    make maintain                                  # all published tables
    make maintain ARGS="--orphan-age-hours 1"      # after an incident (lock held)

For each table, in this order, measuring the table before and after each step:

1. rewrite_data_files   bin-pack small files towards the 128 MB target. Month
                        reprocesses and the hourly mart leave small files;
                        readers pay per file opened.
2. rewrite_manifests    one manifest per partition range instead of one per
                        commit, so query planning stays fast.
3. expire_snapshots     drop snapshots older than --retain-days (default 7),
                        always keeping the last 10 and every tagged snapshot
                        (the Finance before/after audit tags are kept 10 years).
4. remove_orphan_files  delete files no snapshot references: what a killed
                        write leaves behind. Default age 72 h. The SQL
                        procedure refuses < 24 h; because this job holds the
                        pipeline lock no write is in flight, so after an
                        incident a shorter age goes through the Action API.

Holds the pipeline lock: maintenance never runs during a build.
Results: evidence/maintenance/<env>/<run_id>.json
"""

import datetime as dt
import json
import sys

sys.path.insert(0, "/home/jovyan/work")

from pyspark.sql import functions as F  # noqa: E402

from kloudkart import cli  # noqa: E402
from kloudkart.config import STAGING_BRANCH  # noqa: E402
from kloudkart.tables import PUBLISHED_TABLES  # noqa: E402


def table_stats(spark, t: str) -> dict:
    f = spark.table(f"{t}.files").agg(
        F.count("*").alias("data_files"),
        F.coalesce(F.sum("file_size_in_bytes"), F.lit(0)).alias("bytes"),
        F.coalesce(F.avg("file_size_in_bytes"), F.lit(0)).alias("avg_file_bytes"),
        F.coalesce(F.sum((F.col("file_size_in_bytes") < 16 * 1024 * 1024).cast("int")),
                   F.lit(0)).alias("files_under_16mb")).first().asDict()
    f["snapshots"] = spark.table(f"{t}.snapshots").count()
    f["manifests"] = spark.table(f"{t}.manifests").count()
    loc = spark.sql(f"DESCRIBE TABLE EXTENDED {t}").filter("col_name = 'Location'").first()[1]
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(loc)
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    summary = fs.getContentSummary(path)
    f["files_on_disk"] = summary.getFileCount()
    f["bytes_on_disk"] = summary.getLength()
    return {k: (round(v) if isinstance(v, float) else v) for k, v in f.items()}


def drop_published_staging(spark, table: str, runs_table: str) -> str:
    """Drop the WAP staging branch when everything on it is already published.

    A build writes to `staging` and fast-forwards `main` to it, so afterwards the
    branch points at a snapshot of main's history. That ref alone pins the
    snapshot: once compaction rewrites main, expiry cannot free the old files.
    The next build recreates the branch anyway. A staging snapshot that is NOT
    in main's history is an unpublished (failed or rejected) build: we keep it,
    because it is the evidence the post-mortem needs.
    """
    refs = {r["name"]: r["snapshot_id"]
            for r in spark.sql(f"SELECT name, snapshot_id FROM {table}.refs").collect()}
    if STAGING_BRANCH not in refs:
        return "absent"
    staged = refs[STAGING_BRANCH]
    published = spark.sql(
        f"SELECT 1 FROM {table}.history WHERE is_current_ancestor "
        f"AND snapshot_id = {staged}").count() > 0
    if not published:
        # Expiry can cut main's history short; fall back to the run log: the
        # snapshot was published if the run that committed it succeeded.
        published = spark.sql(f"""
            SELECT 1 FROM {table}.snapshots s JOIN {runs_table} r
              ON r.ingest_run_id = s.summary['kk.run_id']
            WHERE s.snapshot_id = {staged} AND r.status = 'succeeded'""").count() > 0
    if not published:
        return "kept: holds unpublished snapshot"
    spark.sql(f"ALTER TABLE {table} DROP BRANCH {STAGING_BRANCH}")
    return "dropped: already published"


def remove_orphans(spark, table: str, older_than: dt.datetime) -> int:
    """Delete files under the table location that no snapshot references.

    The SQL procedure refuses ages under 24 h because a write in flight looks
    exactly like an orphan. This job holds the single-writer pipeline lock, so
    no write can be in flight; after an incident (a build killed mid-write)
    the operator may pass a shorter age and we use the Action API directly,
    which applies the same listing and the same safety checks minus that floor.
    """
    if older_than <= dt.datetime.now(dt.timezone.utc).replace(tzinfo=None) - dt.timedelta(hours=24):
        return spark.sql(f"""CALL lake.system.remove_orphan_files(
                table => '{table}',
                older_than => TIMESTAMP '{older_than:%Y-%m-%d %H:%M:%S}')""").count()
    jvm = spark._jvm
    jtable = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table)
    millis = int(older_than.replace(tzinfo=dt.timezone.utc).timestamp() * 1000)
    result = (jvm.org.apache.iceberg.spark.actions.SparkActions.get(spark._jsparkSession)
              .deleteOrphanFiles(jtable).olderThan(millis).execute())
    it, removed = result.orphanFileLocations().iterator(), 0
    while it.hasNext():
        it.next()
        removed += 1
    return removed


def main() -> int:
    ap = cli.parser(__doc__.splitlines()[0])
    ap.add_argument("--retain-days", type=int, default=7)
    ap.add_argument("--retain-last", type=int, default=10,
                    help="snapshots kept regardless of age (tagged snapshots are always kept)")
    ap.add_argument("--orphan-age-hours", type=float, default=72)
    ap.add_argument("--tables", nargs="*", default=list(PUBLISHED_TABLES))
    ap.add_argument("--skip-compaction", action="store_true")
    ns = ap.parse_args()
    # Maintenance frees space, so it may start with little of it.
    spark, s, ctx = cli.start("maintenance", ns, min_free_to_start_gb=2)
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    report = {}
    with ctx:
        for name in ns.tables:
            t = s.table(name)
            if not spark.catalog.tableExists(t):
                continue    # not created yet: pending migration
            steps = {"before": table_stats(spark, t)}
            with ctx.phase(f"{name}"):
                # Before compaction, while main's history still links back to it.
                steps["staging_branch"] = drop_published_staging(spark, t, s.table("runs"))
                if not ns.skip_compaction:
                    r = spark.sql(f"""CALL lake.system.rewrite_data_files(
                            table => '{t}', strategy => 'binpack',
                            options => map('min-input-files', '2',
                                           'target-file-size-bytes', '{128 * 1024 * 1024}',
                                           'partial-progress.enabled', 'true'))""").first()
                    steps["rewrite_data_files"] = r.asDict()
                    steps["after_compaction"] = table_stats(spark, t)
                    r = spark.sql(f"CALL lake.system.rewrite_manifests(table => '{t}')").first()
                    steps["rewrite_manifests"] = r.asDict()
                older = now - dt.timedelta(days=ns.retain_days)
                r = spark.sql(f"""CALL lake.system.expire_snapshots(
                        table => '{t}', older_than => TIMESTAMP '{older:%Y-%m-%d %H:%M:%S}',
                        retain_last => {ns.retain_last})""").first()
                steps["expire_snapshots"] = r.asDict()
                orphan_before = now - dt.timedelta(hours=ns.orphan_age_hours)
                steps["remove_orphan_files"] = {
                    "files_removed": remove_orphans(spark, t, orphan_before)}
                steps["after"] = table_stats(spark, t)
            report[name] = steps
            b, a = steps["before"], steps["after"]
            print(f"  {name:22s} files {b['data_files']:>6} -> {a['data_files']:>6}  "
                  f"avg {b['avg_file_bytes'] / 1e6:7.1f} -> {a['avg_file_bytes'] / 1e6:7.1f} MB  "
                  f"snapshots {b['snapshots']:>4} -> {a['snapshots']:>4}  "
                  f"on disk {b['files_on_disk']:>6} -> {a['files_on_disk']:>6} files, "
                  f"{b['bytes_on_disk'] / 1e9:6.2f} -> {a['bytes_on_disk'] / 1e9:6.2f} GB")
        ctx.facts["maintenance"] = report
    out = s.evidence_dir / "maintenance" / s.env
    out.mkdir(parents=True, exist_ok=True)
    (out / f"{ctx.run_id}.json").write_text(json.dumps(report, indent=2, default=str))
    return 0


if __name__ == "__main__":
    cli.exit_code(main)
