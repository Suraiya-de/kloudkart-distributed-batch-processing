# ADR-004: Uneven work across tasks (skew)

* Status: accepted
* Date: 2026-12-12
* Deciders: data engineer (author)
* Related: ADR-002 (layout), ADR-003 (duplicates), runtime_report.md §3–4,
  `evidence/stages/tuned-full-v3.md`, `evidence/stages/tuned-full-under-swap.md` (earlier history),
  `evidence/skew/skew_experiments.md`, data_findings.md D-8

## Context

The build runs on one box: 4 cores, 6 GB, `local[4]`. A stage is only as fast
as the slowest of its last four tasks, so one task doing ten times the work of
the others can leave three cores idle. Uneven work can come from three places
in this data, and each was measured, not assumed:

| Source | Size | Where it could hurt |
|---|---|---|
| **A hot key.** Product 10846 carries 13.5 % of all events (D-8: genuine popularity, not an error). Customer 100001, the bulk buyer, carries a large share of order lines (F-11). | 4.36 M of 31.6 M events in the last 6 months | any shuffle keyed on `product_id` or `customer_id` |
| **Uneven input splits.** 30 legacy files hold 35.3 M rows in 1 M-row row groups; the platform era is 9,196 micro-batch files from 3.5 KB (1 row) to 6.4 MB (430 k rows), median 34 KB. Spark packs files into splits by bytes (plus a 1 MB "open cost" per file), not by rows. | 18 of the 89 scan tasks read 88 % of the rows | the raw scan and the key scan (events phase) |
| **The write's shuffle.** Iceberg clusters rows by partition before writing; with a range distribution it first samples the input to find boundaries. | 4.5 GB shuffled in a rebuild | the curated events write |

## Decision

1. **Never shuffle on a hot key. Broadcast the small side instead.** The
   catalogue (1,200 rows), the promotion calendar, the duplicate-id list
   (~430 k ids) and the bulk-buyer list are always joined with an explicit
   `broadcast()` (the `transform`, `marts` and `dq` packages). Aggregations over a hot
   key (`groupBy("customer_id")` for the bulk-buyer rule) are partial: each
   task pre-aggregates its own rows before the shuffle, so the hot key arrives
   as four rows, not four million.
2. **Keep adaptive execution on with skew-join splitting** (`spark.py`,
   profile `tuned`): `adaptive.enabled`, `skewJoin.enabled`,
   `coalescePartitions.enabled`, advisory size 128 MB, 64 shuffle partitions.
   It is the safety net for a join someone adds later on a skewed key; the
   explicit broadcasts above mean it is not needed today.
3. **Write with a hash distribution, not a range distribution**
   (migration M003). Range costs two extra full scans of the input for
   sampling and produced the slowest stage of the first build; hash on the
   partition value (one month = one task group) is enough for the layout
   ADR-002 chose, because there is no sort order inside files to honour.
4. **Accept the uneven input splits.** They do not cost wall-clock time at
   today's volume (below) and the fix (a smaller `maxPartitionBytes`) would
   add tasks to every other read.

## Evidence

**Hot key: what a shuffle join on `product_id` would do** (6 months, 31.6 M
full-width events, `bench/skew_experiments.py`, app `local-1797301254764`):

| variant | wall s | join-stage tasks | task p50 ms | task max ms | max / p50 | biggest partition MB | spill to disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|
| sort-merge join, adaptive off | 56.0 | 64 | 1,063 | 21,690 | **20.4** | 119.3 | 139 |
| sort-merge join, adaptive skew-join on | 56.4 | 38 | 2,691 | 6,546 | 2.4 | 46.8 | 0 |
| **broadcast join (what the pipeline does)** | **28.6** | 19 (scan) | 6,595 | 7,562 | 1.1 | no shuffle | 0 |
| count by product (partial aggregation) | 1.6 | 19 (scan) | 249 | 449 | 1.8 | 0.2 total | 0 |

The hot product's partition is 119 MB against a median of 8 MB; its task runs
22 s while the rest finish in about 1 s, and it is the only task that spills.
Adaptive skew-join splits it (46.8 MB max) and removes the spill, but the join
still shuffles every row and, on this run, took as long as the unaided join
(56.4 s against 56.0 s). The broadcast removes the shuffle altogether and
halves the time. A first version of this experiment carried only
`product_id` through the shuffle (Spark pruned the other columns) and showed
almost no skew: skew is about bytes per task, so it was re-run with
full-width rows, as the pipeline's own joins carry them.

**Uneven input splits: real, but free at this volume.** Stage 40 of the full
rebuild (the key scan, `tuned-full-v3.md`): 89 tasks, median 2.0 s,
max 74.9 s. The 18 heavy tasks are splits full of large
files (legacy months and the busiest platform days); the 71 light ones are
bundles of ~100 tiny micro-batch files each, whose 1 MB open cost fills the
128 MB split long before their rows do. The test that matters is whether the
stage waited on its stragglers: the tasks' run times add up to 1,054 s, and
1,054 s / 4 cores = 263 s, which is exactly the stage's wall time (264 s).
The scheduler kept all four cores busy to the end (heavy tasks started first;
light ones filled the gaps), so the skew ratio of 37 cost nothing. The same
holds for stage 50 (the write's map side, 208 s: 831 s of task time / 4 = 208 s).
The heavy tasks of stage 40 spill 1.1 GB to disk in total, which is the one
real cost, and it is small.

When this would change: at 3x the volume the heavy splits stay 128 MB (the
split size is fixed), there are just three times more of them, so the
balance holds (§ ADR-001 measures the 3x run). If a future export arrived as
a few very large files, the last task would start late and run alone; the
signal to watch is the stage report's "cores busy" column (sum of task time
over stage time x 4, printed by `bench/stage_report.py`) falling well below 1, and the fix is
`spark.sql.files.maxPartitionBytes=32m` for the raw read only.

**The write's shuffle: range distribution was the worst stage of v1.** In the
first full build (`tuned-full-under-swap.md`, events table declared
`WRITE ORDERED BY`, which silently sets `write.distribution-mode=range`):
two sampling stages re-read all the raw files (stages 50 and 51: 163 s + 126 s),
then the range-partitioned write ran 21 tasks of 87–107 s each that spilled
3.3 GB to disk (stage 54: 460 s). With M003 (hash distribution, no sort order)
the write is stage 52 of v3: 25 tasks, 234 s, no spill, and the sampling
stages are gone. Events phase: 1,434 s of stage time (earlier history) to 795 s; whole rebuild
29.4 min (under host swap, earlier history) to 18.1 min.

## Consequences

* Any new join on events or order lines must state its strategy: broadcast if
  the other side is a lookup (it always has been so far), otherwise rely on
  adaptive skew-join and check the stage report's skew column.
  `docs/querying.md` says the same for analysts' ad-hoc queries.
* The skew-join threshold is Spark's default (256 MB) in the pipeline. At
  today's volume no shuffle partition reaches it; the experiment lowered it to
  16 MB for a 6-month sample, and that scaling is recorded in the script.
* The input split imbalance is accepted and monitored, not fixed.

## Alternatives considered

* **Salting the hot key** (adding a random suffix and joining against a
  replicated lookup): needed only when the small side cannot be broadcast.
  Here it always can, and salting adds code that each future reader must
  understand.
* **Repartitioning raw input by rows** (`repartition(n)` after the read):
  costs a full shuffle of 108 M full-width rows to fix a problem that, as
  measured above, costs no wall time.
* **Range distribution for the write** to get sorted files: rejected in
  ADR-002 on query evidence (no pruning gain), and here on cost.
