# ADR-001: Is distributed processing justified, today and at three times the volume?

* Status: accepted
* Date: 2026-12-12
* Deciders: data engineer (author); for Nana's budget question (memo.md)
* Related: runtime_report.md §1, §2, §6, §7; `evidence/baseline/`, `evidence/scale/`;
  ADR-003 (the dedupe algorithm every engine below runs); ADR-004 (skew)

## Context

Two years of history: 107,923,388 raw events in 9,229 Parquet files (2.06 GB
compressed) and 5,310,290 order lines (`cohort_1`; the Pandas, DuckDB and 3x
measurements below ran on an earlier generated history of 107,972,662 events in
9,226 files, within 0.1 % of this size). The targets: a full rebuild in under
20 minutes and one month in under 3 minutes, on "the lab machine": one box,
4 CPU and 6 GB for the job. Nana wants to know whether she must pay for a
cluster, now or when volume triples.

"Distributed processing" here means two separable things:

1. a **distributed engine** (Spark): work split into bounded tasks that spill
   to disk, so memory use does not grow with the data;
2. **distributed hardware** (a cluster of machines).

The engine can run on one machine (`local[4]`), so the question is answered
for each separately.

## Options tried, all measured in the provided containers at their pinned limits

| option | box | 1x result | evidence |
|---|---|---|---|
| A. The analyst's Pandas script (whole history in one process's memory) | laptop, 2 CPU / 2 GB | **fails at 3 % of the history**; survives 2 % (1.57 GiB peak); full history needs ~66 GiB | `evidence/baseline/pandas.jsonl` |
| B. DuckDB 1.4.1, single-process columnar engine with spill, same algorithm as the pipeline | laptop, 2 CPU / 2 GB | OOM-killed in 8–9 s (1.0 and 1.5 GB limits); with the earlier window dedupe it filled its 8 GB spill cap at 86 s | `evidence/baseline/single_machine.md` |
| B. same | Spark box, 4 CPU / 6 GB | **does not finish**: process grows to the 6 GB limit whatever its `memory_limit` (5 GB, 3 GB), then pages (58 M major faults, ~35 % memory pressure) without progress; stopped at 854 s and ~360 s | same |
| C. Spark 4.1, `local[4]`, one machine | Spark box, 4 CPU / 6 GB | **full rebuild 1,084 s (18 min 4 s, `cohort_1`)**; month 152–169 s (6 runs, earlier history) | `evidence/runs/prod/`, `evidence/stages/tuned-full-v2.md` |

Option B was given two chances and a fair configuration (keyed duplicate
removal on narrow keys, `preserve_insertion_order=false`, a spill directory,
threads = CPUs). It fails for the same reason as Pandas, one level down: one
process must hold a hash table of 108 M distinct string ids, plus readers for
9,226 files, and the parts of that it does not account to its own limit are
enough to exceed the box. Spark's per-task memory bound is exactly what
this data needs: the key scan spilled 12.8 GB in memory and 1.1 GB to disk in
bounded pieces and finished.

## At three times the volume

Tripling the data was measured without storing a 3x copy: `bench/scale_test.py`
reads the exports once and emits every row three times with distinct ids
(duplicates stay duplicates inside each copy; the counts check exactly:
323,917,986 rows read, 1,289,787 duplicate ids = 3 x 429,929). A full 3x
rebuild could not be run end to end: it needs ~25 GB of free disk for shuffle
and output and the lab machine has 15–17 GB. What was run:

| measured on the Spark box | 1x | 3x | ratio |
|---|---:|---:|---:|
| events phase, one month (2025-11: 7.2 M raw rows -> 4.66 M curated) | 71.5 s | 159.1 s | 2.23 |
| full-history key scan (108 M -> 324 M rows) | 418.0 s | 958.1 s | 2.29 |

Both scale *below* linearly (fixed costs: file listing, planning, session),
and neither ran out of memory. From those ratios (2.2–3.0 applied phase by
phase to the measured 1x runs):

| at 3x, one machine | estimate | target | verdict |
|---|---:|---:|---|
| full rebuild | 42–54 min (1,084 s x 2.3–3.0) | 20 min | **missed** |
| one month | 4.5–5.5 min (154 s: events 55 s x 2.2, order lines 44 s x 2.2, marts 28 s x 1.6, rest fixed) | 3 min | **missed** |

These are estimates from measured scaling, not a measured 3x rebuild; the
runtime report says so wherever it uses them.

## Decision

1. **A distributed engine: yes, today.** Neither single-process option
   finishes the history on the lab machine, and the reason (memory that grows
   with distinct keys) gets worse with volume. Spark on one machine meets
   both targets at 1x with 1.5 min (full) and 11 s (month) to spare.
2. **Distributed hardware: no, not today.** Nothing in the 1x evidence needs
   a second machine. Buying a cluster now pays for capacity that would sit idle.
3. **At 3x: the same code, a bigger single machine first.** Both targets are
   missed on a 4-CPU box at 3x, but the work is CPU-bound (cores busy ≈ 1.0 on
   the big stages, ADR-004) and scales with cores: the same job on a 16-CPU,
   24–32 GB machine (`local[16]`, one setting) is the cheapest next step and
   should bring a 3x full rebuild back under 20 minutes (~4x the cores for
   ~2.3–3x the work). A cluster becomes the answer only when one machine can no
   longer hold the shuffle on its local disk, or the month target is missed
   on the largest single machine available. Nothing in the code changes:
   `spark.master` moves from `local[4]` to a cluster URL.
4. **Re-measure, do not re-estimate.** When volume reaches ~2x, run
   `make scale-test ARGS="--replicas 2"` and a real rebuild on the candidate
   machine before buying anything.

## Consequences

* The pipeline stays Spark, in `local` mode, with every number in this repo
  reproducible on one laptop-class machine.
* The monthly job, not the full rebuild, is the daily operation: a full
  rebuild is a recovery tool (runbook §2). Missing the 20-minute target at 3x
  delays recovery, not the business; missing the 3-minute month target at 3x
  is the earlier, more important signal.
* Disk, not CPU or memory, is the first resource to run out on the lab
  machine: the 3x run itself could not be stored. The disk guard (12 GB to
  start, cancel below 5 GB) is what makes that safe.

## Alternatives rejected

* **Fix the Pandas script** (read only needed columns, categorical dtypes):
  moves the failure point from 2–3 % to perhaps 10 %, never to 100 %; the
  design keeps everything in one process's memory.
* **DuckDB with a hashed 64-bit key** to shrink the hash table: would change the
  meaning of "same event" (hash collisions silently drop real events), which
  ADR-003 rules out.
* **A managed cluster now:** cost with no measured need; also moves the data
  off the one machine the brief allows.
