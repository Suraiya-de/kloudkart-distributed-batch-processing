# Write-audit-publish branch handling: staging branches, staged writers, publish (fast-forward) and tags.
from __future__ import annotations  # annotations are not evaluated at import time

from ..config import STAGING_BRANCH  # name of the staging branch


class BranchMixin:  # adds the branch methods to RunContext
    def staging(self, table: str) -> str:  # Identifier that reads/writes the table's staging branch.
        """Returns the identifier that points at the staging branch of the given table."""
        return f"{table}.branch_{STAGING_BRANCH}"  # Iceberg branch identifier syntax

    # Writer for `table`'s staging branch, stamped with this run's id. The id lands in the snapshot summary
    # (`kk.run_id`), so every snapshot can be traced to the run that made it, and maintenance can tell a
    # published staging branch from an abandoned one.
    def stage(self, df, table: str):  # returns a writer aimed at the staging branch
        """Returns a writer aimed at the table's staging branch, tagging snapshots with this run's id."""
        return df.writeTo(self.staging(table)).option("snapshot-property.kk.run_id", self.run_id)  # tag with run id

    # Point every staging branch at main's current snapshot. Anything a previous, failed run left on staging is
    # discarded here (its files become orphans that maintenance removes). That is what makes every job safe to re-run.
    def open_staging(self, tables: list[str]) -> None:  # resets each table's staging branch
        """Resets each table's staging branch to main's current snapshot, discarding leftovers of failed runs."""
        for t in tables:  # every table that will be written
            self.spark.sql(f"ALTER TABLE {t} CREATE OR REPLACE BRANCH {STAGING_BRANCH}")  # branch from main

    def staged_snapshot(self, table: str) -> int:  # snapshot id the staging branch points at
        """Returns the snapshot id the table's staging branch currently points at."""
        return self.spark.sql(  # read it from the table's refs
            f"SELECT snapshot_id FROM {table}.refs WHERE name = '{STAGING_BRANCH}'").first()[0]  # the one id

    # Fast-forward main to staging, table by table. Fast-forward refuses if main moved since the branch was
    # opened, so a concurrent writer can never be overwritten silently.
    def publish(self, tables: list[str]) -> None:  # publishes every table
        """Fast-forwards main to staging for each table (fails if main moved) and records the published snapshot ids."""
        for t in tables:  # one table at a time
            self.spark.sql(f"CALL lake.system.fast_forward('{t}', 'main', '{STAGING_BRANCH}')")  # move main forward
            self.published[t] = self.staged_snapshot(t)  # record the snapshot that is now published
        print(f"[{self.run_id}] published {len(tables)} tables", flush=True)  # tell the log

    def tag(self, table: str, name: str, snapshot_id: int, retain_days: int = 3650) -> None:  # names a snapshot
        """Creates or replaces a named tag on a table snapshot, kept for the given days (default 3650)."""
        self.spark.sql(f"ALTER TABLE {table} CREATE OR REPLACE TAG `{name}` "  # first half of the statement
                       f"AS OF VERSION {snapshot_id} RETAIN {retain_days} DAYS")  # second half: which snapshot, how long
