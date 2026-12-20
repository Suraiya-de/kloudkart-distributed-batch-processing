# Post-mortem: rehearsal: one-month job killed mid-write (dev environment)

* Date of incident: 2026-12-20, 15:43–15:44 UTC (deliberate; recovery finished 15:55 UTC)
* Written: 2026-12-20 (same day)
* Author: Suraiya Mohammed; blameless: this describes systems and decisions, not people
* Status: final
* **This is a self-run rehearsal, not the instructor's drill.** I killed the job
  on purpose in the `dev` environment (`KK_ENV=dev`, namespaces `dev_curated`,
  `dev_marts`, `dev_audit`) so that the published `prod` tables were never at
  risk. The instructor's drill may kill the job at a different moment, so it
  still needs its own post-mortem.

## Summary

A `kk month 2026-02` run was started and its Spark process was killed
(`kill -9`, exit 137) about 50 seconds into the `events` phase. No reader could
see anything wrong: `main` stayed on the previous good snapshot of every table.
Recovery followed `runbooks/recovery.md` section 2 and worked, except for one
step: the clean-up command as written did not remove the file the killed job
had left behind. The runbook is fixed.

## Impact on Nana's numbers

* **Nothing a reader could see changed.** Before the kill `main` of
  `dev_curated.events` was snapshot `2217160355987602468` (107,493,893 rows).
  After the kill, `.refs` still showed `main` = `2217160355987602468`, `.history`
  had no new entry, and the row count was still 107,493,893. The marts' `main`
  was also unchanged (`hourly_activity` stayed on `2699207934792393377`).
* Tables touched: only `staging`. The `reference` phase had finished before the
  kill, so `products` and `promotions` were `STAGING AHEAD` in `kk status`
  (unpublished). `events` had not committed anything yet.
* What the kill left on disk: one uncommitted data file in
  `event_ts_month=2026-02/` (an orphan: written, never referenced by a snapshot).
* Rows after recovery: `kk reconcile` shows `unexplained = 0` for 2026-02
  (clickstream 4,419,701 curated + 429,495 duplicates = 4,849,196 raw;
  orders 209,168 = 209,168).

## Timeline (UTC)

| Time | Event | Source |
|---|---|---|
| 15:22–15:42 | `dev` built from scratch: `rebuild-20261220T152238Z-5a94ba`, 1,174 s | `kk status` |
| 15:43:22 | `kk month 2026-02` started: `reprocess_month-20261220T154322Z-f144fe` | `audit.runs` |
| 15:43:38 | `events` phase began | job output |
| 15:44:29 | Spark process killed (`kill -9`); the command exited 137 | rehearsal |
| 15:44:44 | detected: `kk status` shows `NO END RECORD: killed or still running` | `kk status` |
| 15:44:50 | checked `.refs`, `.history`, `.snapshots`, row count: `main` unchanged | spark-sql |
| 15:47 | ran the runbook's clean-up as written (`--orphan-age-hours 1`): removed 0 files | `evidence/maintenance/dev/` |
| 15:48:36 | ran it with `--orphan-age-hours 0`: orphan removed (119 to 118 files, 1.87 to 1.84 GB) | `evidence/maintenance/dev/` |
| 15:49:55 | re-ran `kk month 2026-02`: succeeded in 209 s | `reprocess_month-20261220T154955Z-0b761e` |
| 15:54 | `kk verify-month 2026-02`: IDENTICAL to a full rebuild; `kk reconcile`: unexplained 0 | `evidence/verify/dev/2026-02.json` |

## Detection

Found in 15 seconds with `kk status`, which lists a run with no end record as
`NO END RECORD: killed or still running`. In a real incident nobody would be
watching, so the nightly job (02:00) is what would notice the next morning;
`kk status` is the first command to run.

Note: a killed run leaves **no** evidence JSON in `evidence/runs/` (that file is
written at the end of the run). Its only trace is the start row in `audit.runs`
and the output log. Look in `kk status`, not in the evidence folder.

## Recovery: what the runbook got right and wrong

| Runbook step | Worked as written? | Change made to the runbook |
|---|---|---|
| 1. Find out what readers can see (`kk status`, `.refs`, `.history`, `.snapshots`) | Yes. `main` was the previous run's snapshot; no half-written snapshot exists. | none |
| 2. Exception: killed during `publish` | Not exercised (the kill was in `events`). | none; still untested |
| 3. Fix the cause and re-run the same command | Yes. Staging was re-opened from `main`; the run succeeded and published. | none |
| 4. Clean up with `kk maintain --skip-compaction --orphan-age-hours 1` | **No.** The orphan was 3 minutes old, younger than 1 hour, so 0 files were removed. | Step 4 now says to use `--orphan-age-hours 0` straight after a kill, and explains why that is safe (the lock) |
| 5. Confirm with `kk status` and `kk reconcile` | Yes. | none |

## Contributing factors

* **Deliberate kill; no cause to find.** For a real kill the usual causes are in
  the first lessons of `runbooks/recovery.md` (memory, host reboot).
* **A fixed one-hour age was a hidden assumption.** It protects files that a
  live writer has not yet committed. The pipeline lock already guarantees there
  is no live writer, so the age adds delay and no safety when maintenance runs
  right after a kill. Evidence: `remove_orphan_files: {files_removed: 0}` in the
  first maintenance record.

## What went well

* All-or-nothing commits held: readers never saw a partial month.
* The lock released on its own when the process died; the next job started
  without any manual step.
* The re-run needed no special flags and was verified row for row.
* `kk status` told the whole story in one screen.

## Follow-up actions

| Action | Type (prevent / detect / mitigate) | Owner | Status / commit |
|---|---|---|---|
| Runbook step 4: use `--orphan-age-hours 0` right after a kill | mitigate | Suraiya | done in this change |
| Rehearse a kill during `publish` (runbook step 2 is untested) | detect | Suraiya | open |
| Write the instructor-drill post-mortems (killed job, changed column) after the lab | detect | Suraiya | open: lab not yet held |
