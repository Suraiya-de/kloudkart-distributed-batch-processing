# Post-mortem: <one-line description>

* Date of incident: YYYY-MM-DD, HH:MM–HH:MM UTC
* Written: YYYY-MM-DD (within a day of the incident)
* Author: <name>; blameless: this document describes systems and decisions, not people
* Status: draft | final

## Summary

Two or three sentences: what happened, what Nana's numbers looked like during
it, how it ended.

## Impact on Nana's numbers

* Could a reader (Adwoa, the dashboards, the 5B pipeline) see a wrong or
  half-written result? Prove it from the tables' own history:
  `SELECT * FROM lake.<table>.history` / `.snapshots` / `.refs`.
* Which tables, which months, for how long?
* Rows: `make reconcile` before and after (raw = curated + duplicates +
  quarantined, unexplained = 0).

## Timeline (UTC)

| Time | Event | Source |
|---|---|---|
| | run started (`run_id`) | `make status`, `evidence/runs/` |
| | failure / interruption | job log, Spark UI |
| | detected by | alert, `make status`, a person |
| | recovery started (runbook section) | |
| | recovered; checks passed | `make status`, `make reconcile` |
| | clean-up done | `make maintain` output |

## Detection

How we found out, how long it took, and what would have found it sooner.

## Recovery: what the runbook got right and wrong

| Runbook step | Worked as written? | Change made to the runbook |
|---|---|---|
| | | |

## Contributing factors

Conditions that made the incident possible or worse (no single root cause, no
blame). For each: evidence.

## What went well

## Follow-up actions

| Action | Type (prevent / detect / mitigate) | Owner | Status / commit |
|---|---|---|---|
| | | | |
