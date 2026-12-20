# Runbook: batch pipeline recovery

For whoever is on call when a Kloud Kart history job fails. You do not need to
know how the pipeline works inside. Every command runs from the repository root
on the host; `kk` runs the job inside the Spark container
(type `.\kk.cmd` in PowerShell).

**The one fact that makes this easy:** jobs never write to what readers see.
Every write goes to a `staging` branch of each table; readers (Adwoa, the
dashboards, the 5B pipeline) read `main`. `main` moves only at the very end of a
run, after the row reconciliation and the quality checks pass. So a run that
died part-way has **not** changed anything anyone can see, and re-running the
same command is the recovery.

| Situation | Go to |
|---|---|
| Did last night's run finish? | [1](#1-did-the-run-finish) |
| A run failed or was killed | [2](#2-recover-from-a-failed-run) |
| One month needs re-processing | [3](#3-re-run-one-month-safely) |
| Published numbers are wrong: go back | [4](#4-roll-a-table-back-to-a-known-good-version) |
| A run refuses to start | [5](#5-a-run-refuses-to-start) |
| A run stopped with "schema contract violation" | [6](#6-new-export-with-a-changed-column) |

Before anything: `kk ps` (containers up?) and `df -h /` (at least 12 GB free;
a run refuses to start below that and cancels itself below 5 GB).

---

## 1. Did the run finish?

```bash
kk status
```

Read the first table, **Last runs**:

| `outcome` | Meaning | Action |
|---|---|---|
| `succeeded` | Finished and published. | None. |
| `failed` | Stopped with an error; `message` says which. Nothing was published if it failed before `publish`. | [Section 2](#2-recover-from-a-failed-run) |
| `NO END RECORD: killed or still running` | The process died without writing its end record (killed, OOM, host reboot), or it is still running. | Check `docker exec kloudkart-spark-1 pgrep -af spark-submit`. Nothing running: treat as failed. |

Then the second table, **Published (main) vs staging**: one row per table. After a
successful run `main` and `staging` point at the same snapshot (or staging is
absent because maintenance tidied it). A table whose `staging` is ahead of
`main` holds an **unpublished** run: data readers never saw.

Evidence for any run: `evidence/runs/prod/<run_id>.json` (phase timings, facts,
Spark settings, what was published) and, in the lake, `audit.runs`,
`audit.reconciliation`, `audit.dq_results`.

## 2. Recover from a failed run

1. **Find out what readers can see.** `kk status`, second table. In the normal
   case every table's `main` is still the previous good run's snapshot.
   Prove it from the table's own history (this is what the drill asks):

   ```sql
   -- in the SQL shell: docker exec -it kloudkart-spark-1 spark-sql
   -- (in a notebook: one statement per q(""" ... """) call, see docs/querying.md)
   SELECT made_current_at, snapshot_id, is_current_ancestor
     FROM lake.curated.events.history ORDER BY made_current_at DESC LIMIT 5;
   SELECT committed_at, snapshot_id, operation, summary['kk.run_id'] AS run
     FROM lake.curated.events.snapshots ORDER BY committed_at DESC LIMIT 5;
   SELECT name, type, snapshot_id FROM lake.curated.events.refs;
   ```

   The killed run's snapshot, if it got as far as committing one, carries its
   `run` id and is referenced only by `staging`; `main` points at the previous
   run's snapshot. An Iceberg commit is all-or-nothing, so there is no such thing
   as a half-written snapshot: files written before the kill and never committed
   are invisible orphans.

2. **Exception: killed during `publish`.** Publishing fast-forwards the tables
   one after another (curated first, marts last). If the run log shows the
   `publish` phase started (`evidence/runs/.../<run_id>.json`, `phases`) but no
   end record, some tables may be on the new run and others on the old. Either
   re-run (step 3, which republishes everything) or roll every table back to the
   last good run ([section 4](#4-roll-a-table-back-to-a-known-good-version)).

3. **Fix the cause, then re-run the same command.** The `message` in `kk status`
   names it (a failed check names the check and the numbers). A full rebuild
   (`kk rebuild`) or one month (`kk month YYYY-MM`) both re-open staging
   from `main`, discarding whatever the failed run left there.

4. **Clean up what the failed run left behind** (files on disk that no snapshot
   references, plus the stale staging branch):

   ```bash
   kk maintain --skip-compaction --orphan-age-hours 0
   ```

   Use `0` straight after a kill. The files the killed job wrote are minutes
   old, and `--orphan-age-hours 1` skips anything younger than an hour (the
   rehearsal removed 0 files with it). Age 0 is safe here because the lock
   below means no live write exists. Use `1` or more only for a routine
   clean-up that might overlap something you are not sure has stopped.

   Safe while nothing else runs: maintenance takes the same lock as the builds,
   so it can never mistake a live write for an orphan. Iceberg's own procedure
   refuses ages under 24 h for that reason; the job then uses the Action API,
   because the lock gives the guarantee the 24 h rule exists to provide. A
   staging branch is dropped only if it is already published; an unpublished
   one is kept for the post-mortem, and the next build replaces it.

5. Confirm: `kk status` (new run `succeeded`) and `kk reconcile` (every raw
   row accounted for, `unexplained = 0`).

## 3. Re-run one month safely

```bash
kk month 2025-11            # reprocess November 2025 only (target: < 3 min)
kk verify-month 2025-11     # optional: proves other months are untouched
```

What it does: reads only the export folders that can contain that month's rows
(its own arrival folders plus the 10 days after month end, for late arrivals),
replaces only that month in the curated tables, re-applies Finance corrections,
rebuilds that month of the hourly mart and the (tiny) promotion tables, and
publishes through the same reconciliation and checks as a full rebuild.

Safe to repeat: running it twice produces the same tables (the verify job proves
this by comparing before/after row by row). Do **not** run two jobs at once; the
second waits for the lock and then fails with a message naming the holder.

## 4. Roll a table back to a known-good version

Roll back to **a run**, not to an arbitrary snapshot: the marts are computed from
the curated tables, and every successful run recorded the exact snapshot it
published for each table, all checked together.

```bash
kk status                                   # pick the last good run_id
kk rollback <run_id> --dry-run    # shows current -> target per table
kk rollback <run_id>
```

Undoing Finance's corrections (they are tagged when applied):

```bash
kk rollback tag corrections-before --tables order_lines
# also available: finance-<raised_on>-before / -after, corrections-after
```

Then re-run the marts so the promotion figures match: `kk month <any month>`
rebuilds the promotion tables whole. A rollback rewrites no data and deletes
nothing; roll forward the same way with a later run id.

Limits: maintenance expires snapshots older than 7 days (keeping the last 10);
an expired snapshot cannot be restored and the dry run says `MISSING`. Tagged
snapshots are kept 10 years.

## 5. A run refuses to start

| Message | Cause | Action |
|---|---|---|
| `another pipeline run holds .../kk-pipeline-prod.lock` | A job is running (or a shell holds the lock). | Wait. `kk status` shows which run. The lock is released by the kernel when the holder dies, so a stale lock is impossible. |
| `only N GB free on the lake/temp disk; a run needs at least 12 GB to start` | Disk. | `kk maintain` (compaction and expiry free old files); remove scratch scale copies under the data volume; `docker builder prune`. Never delete anything under `data/history`: the raw exports are evidence. |
| `free disk fell below 5 GB ... all Spark jobs cancelled; main is unchanged` | Disk filled during the run. | Same; then re-run. Nothing was published. |
| Exit 137 / `OOM` | Container memory (6 GB). | Another Spark job was running at the same time; run one at a time. |

## 6. New export with a changed column

The pipeline checks every export file's columns and types against a known
contract **before** reading any data. A file that matches no contract stops the
run with `SchemaContractViolation`, listing every offending file and the exact
column differences. Nothing is published.

1. Do **not** edit, move or delete the file: exports are evidence.
2. Decide with the data owner whether the change is legitimate.
3. If it is, add a new contract version in `kloudkart/schemas/` with the
   mapping to the curated columns, add a test in `tests/`, then re-run.
4. If it is not, the export system must re-send; until then the run keeps
   stopping loudly, which is the intended behaviour.

A common cause is not a data change at all but a stray file: JupyterLab saves
`Untitled.ipynb` (and a hidden `.ipynb_checkpoints/` folder) into whichever
folder is open in its file browser. A notebook is not an export, so it is safe
to delete, with its `.ipynb_checkpoints/` folder, then re-run:

```
docker exec kloudkart-spark-1 rm -rf "<folder>/Untitled.ipynb" "<folder>/.ipynb_checkpoints"
```

Keep scratch notebooks under `work/`, never under `data/`.

## Lessons from drills

Two post-mortems so far:
[postmortems/2026-12-13-stray-notebook-oom-kills-wrong-cohort.md](../postmortems/2026-12-13-stray-notebook-oom-kills-wrong-cohort.md)
(a real incident) and
[postmortems/2026-12-20-rehearsal-job-killed-mid-write.md](../postmortems/2026-12-20-rehearsal-job-killed-mid-write.md)
(a self-run rehearsal of a killed job, in `dev`).
Record each new one in `postmortems/` (copy `TEMPLATE.md`), then add its lesson here.

* **A notebook's Spark session and a `kk.cmd` job do not fit in the 6 GB
  container together.** Exit 137 or a silent stop (no traceback, no run record)
  means the kernel killed the job for memory. Shut notebook kernels down (not
  just restart) before a job; `SparkUI could not bind on port 4040` in the job's
  output means another session is still running.
* **After a kill, clean up with `--orphan-age-hours 0`, not 1.** The killed
  job's file is younger than an hour, so the 1-hour setting leaves it behind.
  A killed run also leaves no evidence JSON; find it with `kk status`.
* **The cohort name is the generator's seed.** `cohort_1`, `Cohort-1` and
  `Cohort_1` produce three different datasets. Copy the name exactly; after
  changing it, empty the data and lake volumes, then run `generate`, `migrate`
  and `rebuild` again.
