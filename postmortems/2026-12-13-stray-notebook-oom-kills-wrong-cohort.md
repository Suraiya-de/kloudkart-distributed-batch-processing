# Post-mortem: a stray notebook, three out-of-memory kills and a history built from the wrong cohort name

* Date of incident: 2026-12-13 to 2026-12-14 (first failure 09:30 UTC on 13 December; correct rebuild published 12:45 UTC on 14 December)
* Written: 2026-12-15
* Author: Suraiya Mohammed; blameless: this document describes systems and decisions, not people
* Status: final

## Summary

Three separate problems stacked up while building the history for the first
time. A scratch notebook saved inside the raw data folder failed the schema
contract. Three rebuilds were killed by the kernel for memory, the first two
because a notebook's Spark session shared the 6 GB container and the third at
the `marts` phase with the container busy. And the whole history had
been generated under the cohort name `Cohort-1` when the name to use was
`cohort_1`; the cohort name is the generator's seed, so every number and every
table was for a different dataset. The data and lake volumes were emptied and
rebuilt; nothing wrong was ever published on top of the right data.

## Impact on the numbers

* **Could a reader see a wrong or half-written result?** The contract failure
  stopped the run at `discover_and_validate_sources`, before any table was
  written (`evidence/runs/prod/rebuild-20261213T093028Z-2c849b.json`, status
  `failed`, `published` empty). The out-of-memory kills left no run record
  (`NO END RECORD` in `make status`); a run that dies before `publish`
  leaves `main` where it was (ADR-006), but the table history was not queried
  for those runs, so that is the design guarantee, not something proved here.
* **The wrong-cohort history was complete and published.** The rebuild on
  `Cohort-1` data succeeded and published
  (`rebuild-20261213T102426Z-7391cd`, 1,075 s). Every figure in the reports
  written from it was for the wrong dataset until the volumes were emptied and
  `cohort_1` was rebuilt (`rebuild-20261214T122726Z-731b6d`, 1,084 s).
* **Rows:** `make reconcile` passes on the `cohort_1` run (raw = curated +
  duplicates + quarantined, unexplained = 0); there was no reconciliation
  question about the wrong-cohort data, which was internally consistent.

## Timeline (UTC)

| Time | Event | Source |
|---|---|---|
| 13 Dec 09:30 | rebuild fails in 40 s: `SchemaContractViolation`, 2 files that match no accepted schema (a notebook and its checkpoint folder in `clickstream/`) | `rebuild-20261213T093028Z-2c849b.json` |
| 13 Dec, after 09:30 | with the notebook removed, a rebuild stops at `events` with no traceback: killed for memory with a notebook kernel's Spark session alive (port 4040 warning); the next one stops at `marts` | job output; no run record |
| 13 Dec 10:24 | rebuild on `Cohort-1` data succeeds in 1,075 s and publishes | `rebuild-20261213T102426Z-7391cd.json` |
| 13-14 Dec | cohort name corrected to `cohort_1`, both volumes emptied, `generate`, `migrate`, `rebuild`; this rebuild is killed at `marts` again | job output |
| 14 Dec 01:25 | the retry finishes but records 20,409 s: the PC slept during it | `rebuild-20261214T012551Z-ed678e.json` |
| 14 Dec 12:27 | clean timed rebuild on `cohort_1`: 1,084 s | `rebuild-20261214T122726Z-731b6d.json` |

## Detection

* The contract failure was loud and immediate: the run stopped with the file
  names in the message.
* The memory kills were silent (exit 137, no traceback). They were recognised
  from the container's out-of-memory counter and from `kk status` showing a
  run with no end record.
* The wrong cohort name was noticed by a person, not by the pipeline: nothing
  in the tables says which cohort produced them. It was found when the name in
  the instructions was compared with `.env`.

## Recovery: what the runbook got right and wrong

| Runbook step | Worked as written? | Change made to the runbook |
|---|---|---|
| remove the offending raw files, re-run | yes | stray-notebook fix added to `runbooks/recovery.md` (keep scratch notebooks under `work/`) |
| "exit 137 means out of memory" | the section existed in spirit but not in words | lesson added: notebook Spark vs the 6 GB container |
| change cohort, regenerate, rebuild | not covered | lesson added: the cohort name is the seed; empty both volumes first |

## Contributing factors

* The raw data folder and the notebook working folder are both under the user's
  Jupyter home, so an `Untitled.ipynb` can land inside `clickstream/`
  (evidence: the two files named in the failed run's message).
* One container holds both Jupyter and the batch jobs, and a notebook Spark
  session needs ~400 MB of the 6 GB the rebuild is sized for.
* A container's environment is fixed when it is created: after `.env` changed,
  the running container still said `Cohort-1` until it was recreated with
  `docker compose up -d`.
* No check ties the data in the volumes to the cohort name in `.env`.
* The host was allowed to sleep during a 20-minute job.

## What went well

* The contract check refused the bad input before writing anything.
* A rebuild is idempotent: every retry started from the published state.
* The run records made the 5.7-hour outlier explainable (all of it in one
  phase, none in Spark) and let a clean timed run replace it as the headline.

## Follow-up actions

| Action | Type (prevent / detect / mitigate) | Owner | Status / commit |
|---|---|---|---|
| Document the stray-notebook, memory-kill and cohort-name lessons in the runbook | mitigate | Suraiya Mohammed | done |
| Record the cohort name in the run record so a mismatch is visible | detect | Suraiya Mohammed | open |
| Refuse to start a job when another Spark session holds port 4040 in the container | prevent | Suraiya Mohammed | open |
| Keep the machine awake for long jobs (stated in the runbook) | prevent | Suraiya Mohammed | open |
