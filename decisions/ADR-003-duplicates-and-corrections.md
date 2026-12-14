# ADR-003: How duplicates and Finance's corrections are applied

* Status: accepted
* Date: 2026-12-12
* Deciders: data engineer (author); reviewed against Finance's correction list of 2026-09-18
* Related: data_findings.md F-04, F-08, F-09; ADR-002 (layout); ADR-006 (write-audit-publish); runbooks/recovery.md

## Context

Three kinds of "the same fact appears more than once" are in the exports, and
one list of facts that must override what the exports say:

| What | Size (full history) | Evidence |
|---|---|---|
| Re-sent events: the platform re-sent 3 days of events into `ingest_date=2026-02-16/part-00001-resend.parquet` | 429,495 event ids twice, byte-identical payloads | profile `duplicate_event_ids`: n=2, variants=1 |
| Re-exported order month: November 2025 exported on 2025-12-02 and again on 2026-01-05 | 220,811 order lines twice; 31,012 of them changed status (pending -> delivered/cancelled/returned); **no** quantity, price, discount or time differs | profile `order_line_copies`, `reexport_status_transitions` |
| Finance's correction list | 1,891 rows: 1,884 apply, 2 exact duplicate rows, 5 refer to order lines that exist in no export ("customer complaint refund", ids KK-9xxxxxxx) | profile `corrections_summary`, `corrections_exact_duplicate_rows` |

Nana must be able to show an auditor the figures before and after the
corrections, and Finance later asked that every corrected line say why.

## Decision

1. **Events are unique by `event_id`; the first copy to arrive wins.**
   "First" = earliest arrival folder, then file name: deterministic, so a
   single-month reprocess keeps exactly the row a full rebuild keeps.
   `copies_received` on every curated event records how many copies came
   (the reconciliation counts removed duplicates from it). Two copies with
   the same id and *different* content stop the run (`raise_error`): an id
   that is not a reliable key is a question for the platform team, not
   something to resolve by picking one.
2. **Order lines are unique by `(order_id, line_no)`; the latest export
   wins**, because a later export is the order system's later knowledge
   (final statuses). `export_copies` records the count. A re-export that
   changed money fields would also win, and is measured on every profile run
   (today: zero such lines).
3. **Corrections are applied by `MERGE` on the staging branch, after the
   lines are written and before publication**, inside the same run. Every row
   of the list gets exactly one outcome in `curated.finance_corrections`:
   `applied`, `duplicate_in_file`, `conflicting_amounts`,
   `no_matching_order_line`, `invalid`. Only `applied` rows change data;
   conflicting amounts for one line are never guessed (none today); orphans
   are reported to Finance (warning-level DQ check, not a failure).
4. **Before/after is kept by Iceberg tags**, not by copies of data:
   `finance-<raised_on>-before` / `-after` (and moving `corrections-before` /
   `-after`) point at the snapshots on either side of the merge, retained 10
   years and therefore never removed by snapshot expiry. The original value
   also stays on every line (`discount_ghs_exported`), and after M002 the
   reason, list date and run (`correction_reason`, `correction_raised_on`,
   `corrected_in_run`).
5. Corrections are **re-applied on every rebuild and every reprocess of an
   affected month** (idempotent: setting a discount to Finance's value twice
   is the same as once), so no rebuild can silently drop them.

## Consequences

* Readers never see uncorrected lines: the merge happens before `main` moves
  (write-audit-publish, ADR-006; runbooks/recovery.md).
* The auditor's question is one query each side (`VERSION AS OF
  'finance-2026-09-18-before'`), and a third shows which lines and why.
* Finance's list is treated as an input like the exports: a new list file
  means a new run, a new pair of tags, and the old pair stays.

## Alternatives rejected

| Alternative | Why not | Cost if we had chosen it |
|---|---|---|
| `dropDuplicates(["event_id"])` / window over full rows | Picks an arbitrary or sort-heavy copy; on the full history the window shuffled 10.7 GB and spilled 69 GB (runtime_report.md §3; evidence/stages/v1-window-dedupe-full-live-*.json) | 15+ min per rebuild, non-deterministic lineage |
| Keep all copies, de-duplicate in queries | Every analyst query must remember; Black Friday 2025 doubled for anyone who forgets | Wrong numbers in exactly the promotion Nana asked about |
| First export wins for orders | Keeps 31,012 lines as "pending" that are known to be delivered, cancelled or returned | Revenue of Nov 2025 over-stated by the 1,751 lines later cancelled |
| Apply corrections in a separate later job | A window in which `main` shows uncorrected numbers; a rebuild without the second job silently drops them | Two versions of the truth in circulation |
| Write corrected values only, no tags | "Before" figures would need a replay of old code | Auditor question unanswerable from the table itself |
| Apply orphans/duplicates "best effort" | Orphans have no line to attach to; a duplicate applied twice is harmless today but a conflicting pair would be a guess | Silent, unexplainable adjustments |
