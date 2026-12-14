# Runtime report: Kloud Kart history

Every number below was taken inside the provided containers with their pinned
limits (Spark: 4 CPU / 6 GB; laptop: 2 CPU / 2 GB), read back from files under
`evidence/` that the run itself wrote. No limit was raised for any measurement.
The resources folder ships no measurement template, so every measurement uses
the same fields: **what ran, on what data, under which limits, the command that
reproduces it, the result, and the evidence file**.

**Which data.** The published history is `cohort_1` (107,923,388 events in 9,229
files, 5,310,290 order lines). Its full rebuild is measured in §2 and §5. Every
other measurement in this report (§1, §3, §4, §6, §7, §8, and the stage-level
detail in §2) was taken on the first generated history (107,972,662 events in
9,226 files, 5,301,916 order lines): the same generator, within 0.1 % of the
size and with the same defects, but a different cohort name, so not the same
bytes. Those measurements have not been repeated on `cohort_1`.

| § | Measurement | Verdict |
|---|---|---|
| 1 | Pandas script on the 2 GB laptop | fails at 3 % of the history; survives 2 % at 1.57 GiB |
| 2 | The full rebuild in Spark, with stage evidence | 18 min 4 s (job, `cohort_1`), all rows reconciled |
| 3 | Tuning: partitions, shuffle, adaptive execution, dedupe, write distribution | 330 -> 220 s on a 10 % sample; 29.4 -> 18.5 min full |
| 4 | File layout: partitioning, file size, compression, sort | monthly, zstd, ~60 MB files, unsorted |
| 5 | The targets: 20 min full, 3 min one month | **both met at 1x** |
| 6 | Single-machine alternative (DuckDB) | does not finish on either box |
| 7 | Three times the volume | both targets missed on this box (estimated from measured 3x scaling) |
| 8 | Table maintenance: compaction, expiry, orphans | events 3.26 -> 1.66 GB on disk; 64 -> 1 files for corrections |


## 1. The analyst's Pandas script on the laptop

| | |
|---|---|
| What ran | `resources/analyst_promo_report.py`, unmodified |
| Where | compose service `pandas` (profile `baseline`): 2 CPU, 2 GB, no swap inside the limit |
| Data | the first generated history (earlier cohort name, same generator) at 1 %, 2 % (`dev`), 3 %, 5 %, 10 % and 100 % (`bench/generate_scales.sh`) |
| Probe | `bench/mem_probe.py`: kernel cgroup peak (`memory.peak`), sampled cgroup memory every 0.75 s, peak RSS of the child, OOM-kill flag |
| Command | `bash bench/pandas_baseline.sh` |
| Evidence | `evidence/baseline/pandas.jsonl`, `evidence/logs/pandas_baseline.log`, `evidence/baseline/report_*.csv` |

| scale | events | order lines | result | wall s | peak memory (cgroup) | peak RSS |
|---|---:|---:|---|---:|---:|---:|
| 1 % | 1,078,526 | 53,272 | finished, 74 promotions | 30.1 | 0.91 GiB | 0.84 GiB |
| 2 % (`dev`) | 2,161,783 | 106,135 | finished, 74 promotions | 34.6 | 1.57 GiB | 1.48 GiB |
| 3 % | ~3.2 M | ~159 k | **killed by the kernel (OOM, exit 137)** | 35.6 | 2.00 GiB (limit) | 1.94 GiB |
| 5 % | ~5.4 M | ~265 k | **OOM-killed** | 34.3 | 2.00 GiB | 2.03 GiB |
| 10 % | ~10.8 M | ~530 k | **OOM-killed** | 29.1 | 2.00 GiB | 2.03 GiB |
| 100 % | 107,972,662 | 5,301,916 | **OOM-killed while still reading files** | 23.1 | 2.00 GiB | 2.02 GiB |

**Largest scale it survives: 2 % of the history** (2.16 M events). At 3 % it is
killed. Every fact below is visible in the probe's memory timeline:

* **Where it dies.** For 1–10 % the first ~22 s read 9,198 files one by one into
  a Python list of DataFrames (memory climbs slowly, 0.12 to 0.27 GiB). Then
  `pd.concat` builds one frame from them while the list is still alive, and the
  `merge` with the catalogue makes a second full copy with one more column:
  memory jumps from 0.3 to 1.7 GiB in ten seconds and the kernel kills the
  process at the 2 GiB line. At full scale it never gets that far: the list of
  9,226 per-file frames alone passes 2 GiB at 23 s.
* **Why.** The script holds every event, every column, in memory at once,
  and holds it two or three times over at the peaks (list + concatenated frame +
  merged frame). String ids (`event_id`, `session_id`, `order_id`) are Python
  objects: ~60–80 bytes each instead of the 8–16 bytes they take in Parquet.
  The peak cost is ~610 MiB per million events (slope between the 1 % and 2 %
  runs), so the full history would need **~66 GiB** of memory to finish:
  33x what the laptop has. It is not a matter of a bigger laptop.
* **What that means for the decision.** Re-writing the script to read only the
  needed columns would move the line (maybe to 10 %), not remove it: any design
  that materialises the whole history in one process's memory fails. A design
  that streams through the data in bounded memory is required; section 2 (one
  machine, distributed engine) and section 6 (one machine, single-process
  columnar engine) are the two candidates measured.

## 2. The same job in Spark, with stage evidence

| | |
|---|---|
| What ran | `make rebuild` (jobs/rebuild.py): every source read with its explicit schema, validated, de-duplicated, corrected, reconciled, marts built, published |
| Where | `kloudkart-spark-1`: Spark 4.1.2 `local[4]`, 4 CPU / 6 GB, profile `tuned` (`kloudkart/spark.py`) |
| Run | `rebuild-20261214T122726Z-731b6d`, app `local-1797251238426`, 2026-12-14, `cohort_1` |
| Evidence | `evidence/runs/prod/rebuild-20261214T122726Z-731b6d.json` (phases, facts); `evidence/stages/tuned-full-v2.{md,json}` (history-server REST API: every stage's tasks, shuffle, spill, task-time spread; captured on the earlier history) |

| phase | s | what dominates (stage evidence) |
|---|---:|---|
| events | 801 | 108 M rows decoded once by the key scan (stage 40: 262 s, 1.6 GB shuffle, 1.1 GB spill), then again for the write (stage 50: 257 s map side, 4.5 GB shuffle; stage 52: 217 s write, no spill) |
| order_lines | 97 | 5.3 M lines, 2.1 GB spilled in memory, 139 MB to disk |
| finance_corrections | 25 | MERGE of 1,884 corrections into staging |
| reconcile_and_quality_gate | 56 | row accounting against Parquet footers + the error-severity quality checks (`kloudkart/dq.py`) |
| marts | 90 | hourly mart (90 k rows) from events and lines; promotion figures from the hourly mart |
| other (sources, reference, publish) | 14 | |
| **total** | **1,084** | min free disk during the run 985.93 GB (the earlier run had 12.34 GB; different host disk) |

Why Spark finishes where Pandas cannot: no step holds the history in memory.
The key scan's 12.8 GB of aggregation state was spilled in bounded pieces
(1.1 GB reached disk); the largest single task used well under its share of
the 6 GB. Every one of the 107,923,388 raw events is accounted for
(107,493,893 curated + 429,495 duplicates + 0 unexplained;
`lake.audit.reconciliation`).

Where the time goes, honestly: the events phase is 74 % of the run and is
bound by Parquet decode and hashing on 4 cores (the big stages keep all four
cores busy: task time / (stage time x 4) = 1.00 for stage 40, ADR-004). The
raw files are decoded twice (key scan, then write); merging both passes would
need the whole curated history in memory or on disk once more, so two cheap
scans were kept.

## 3. Tuning: before and after

Two kinds of evidence. **The ladder:** the same full rebuild of a 10 % sample
(10.8 M events, but the full 9,198 + 25 files, so per-file costs are at full
scale) under one profile at a time, each step its own Spark application with a
stage report from the history server. **The full-scale fixes:** the two
changes found in the stage evidence of the first full rebuild, measured on the
whole history.

| | |
|---|---|
| Command | `bash bench/tuning_ladder.sh` (profiles in `kloudkart/spark.py`; `KK_ENV=bench`, so production tables are never touched) |
| Where | Spark box, 4 CPU / 6 GB, one step at a time, nothing else running |
| Evidence | `evidence/tuning/ladder.jsonl` (wall time, app id per step), `evidence/stages/tuning-<step>.{md,json}` (stages, tasks, shuffle, spill, skew) |

### 3a. Partitions, shuffle and adaptive execution (10 % sample)

| step | change from the step above | wall s | tasks | shuffle written MB | spill to disk MB | events phase s | marts phase s (tasks) |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 | Spark 4.1 defaults (adaptive execution already on) | 330 | 12,171 | 1,337 | 0 | 194 | 56 (704) |
| 2 | adaptive execution **off** | 394 | 18,477 | 1,368 | 0 | 199 | 108 (3,672) |
| 3 | still off, shuffle partitions 200 -> 48 | 316 | 12,072 | 1,336 | 0 | 180 | 76 (936) |
| 4 | **production profile `tuned`**: adaptive on, 64 partitions coalesced to 128 MB, small files packed into one read task (1 MB open cost), driver-side file listing, zstd shuffle files, 75 % of heap for execution | **230** | **692** | **611** | 0 | **121** | 61 (284) |
| 7 | step 4 repeated at the end (noise check) | 220 | 692 | 611 | 0 | 112 | 62 (284) |

What moved the time:

* **Adaptive execution matters most on the small stages.** Turning it off
  (step 2) adds 64 s, almost all in the marts (56 s -> 108 s): without it every
  small aggregation runs 200 tasks of a few kilobytes each. Fixing the
  partition count by hand (step 3) recovers part of that; adaptive coalescing
  does it per stage without a guess.
* **Tasks, not data, were the cost at this scale.** Defaults ran 12,171 tasks
  for 10.8 M events: 9,811 in the events phase, because Spark listed the
  9,198 files with a distributed job (one task per file) and packed only a few
  micro-batch files into each read task (4 MB default open cost). With
  driver-side listing and a 1 MB open cost the events phase runs 189 tasks and
  takes 121 s instead of 194 s.
* **zstd for shuffle files** halves the bytes the shuffle writes to the
  laptop disk (1,337 -> 611 MB here; 6.1 GB instead of ~12 GB in a full
  rebuild), which is what the disk guard watches.
* Run-to-run noise: steps 4 and 7 are the same profile, 230 s and 220 s:
  differences under ~5 % are not evidence.

### 3b. The two full-scale fixes (whole history)

| change | before | after | evidence |
|---|---|---|---|
| **Duplicate removal on narrow keys** instead of a window over full rows (ADR-003): one aggregate over (event id, hash of the payload, file order) finds the 429,929 duplicated ids and accounts for every row in the same pass; the write keeps the first copy with a broadcast join | window: 10.7 GB shuffled, 69 GB spilled (live snapshot of the first build) | key scan: 1.6 GB shuffled, 1.1 GB spilled to disk | `evidence/stages/v1-window-dedupe-full-live-*.json`, `tuned-full-v2.md` stage 40 |
| same, on the 10 % ladder sample | step 5: 270 s, 1,011 MB shuffled, 670 MB to disk | step 4/7: 220–230 s, 611 MB, 0 MB | `tuning-5-tuned-window-dedupe.md` |
| **Hash write distribution** instead of range (migration M003; ADR-004): range sampling re-read all raw files twice and its write spilled | v1: sampling stages 163 s + 126 s, write stage 460 s with 3.3 GB spill | v2: no sampling stages, write stage 217 s, no spill | `tuned-full-under-swap.md` vs `tuned-full-v2.md` |
| same, on the 10 % ladder sample | step 6: 258 s, 200 MB to disk | step 7: 220 s, 0 MB | `tuning-6-tuned-range-write.md` |
| **Both together, full rebuild** | 1,763 s (29 min 23 s; host swapping, so partly inflated) | **1,108 s (18 min 28 s)** | `evidence/runs/prod/rebuild-*` |

Settings tried and not kept: daily partitions and sorted files (§4, ADR-002);
a smaller `maxPartitionBytes` to even out input splits (ADR-004: the big
stages already keep all four cores busy, so it would add tasks and gain nothing).

## 4. File layout experiments

Full write-up and decision: `decisions/ADR-002-curated-table-layout.md`.
Script: `make layout-experiments` (`bench/layout_experiments.py`). Data: the
last 6 months of curated events (31.6 M rows) copied into throw-away tables;
three queries in the shape of real questions, each run once to warm up and
three times measured (median); bytes and files from Iceberg's scan metrics.
Evidence: `evidence/layout/layout_experiments.{md,json}`.

| layout | files | MB | write s | Adwoa 90 days: s / MB read / files | flash 2 h: s / MB read | full scan s |
|---|---:|---:|---:|---|---|---:|
| raw exports as they arrived | 186 | 537 | - | 3.42 / 537 / 186 | 0.74 / 537 | 3.08 |
| **monthly, zstd, unsorted (chosen)** | 7 | 503 | **95** | 1.65 / 260 / 4 | 0.30 / 78 | 0.89 |
| monthly, zstd, sorted | 11 | 499 | 136 | 1.53 / 259 / 6 | 0.29 / 78 | 0.79 |
| daily, zstd, sorted | 188 | 472 | 139 | 1.83 / 240 / 93 | 0.15 / 3 | 1.38 |
| daily, 8 MB files (un-compacted daily writes) | 184 | 472 | 108 | 1.69 / 239 / 91 | 0.13 / 3 | 1.28 |
| unpartitioned, sorted | 5 | 503 | 138 | 1.49 / 283 / 3 | 0.42 / 110 | 0.83 |
| monthly, snappy | 12 | 699 | 135 | 1.41 / 362 / 7 | 0.30 / 109 | 1.02 |
| monthly, gzip | 11 | 493 | 154 | 1.36 / 255 / 6 | 0.34 / 77 | 0.77 |

What the numbers say: zstd is 28 % smaller than snappy for the same speed;
daily partitions read 17x more files for no gain on Adwoa's 90-day question
(they win only the 2-hour flash query, already 0.3 s); sorting inside files
costs 43 % more write time and buys no file skipping on these queries; the raw
exports are 2–4x slower to query than any curated layout.

## 5. Did the targets hold?

| target | measured | runs | verdict |
|---|---|---|---|
| full rebuild < 20 min | **18 min 4 s** job time (`cohort_1`) | `rebuild-20261214T122726Z-731b6d` | met, 1 min 56 s to spare |
| one month < 3 min, other months untouched | **152–169 s** (6 runs: 2025-11 x3, 2026-02, 2026-03 x2); 2 min 47 s wall for 2025-11 | `evidence/runs/prod/reprocess_month-*` | met |
| month = full rebuild for that month | identical row-for-row for 2025-11, 2026-02, 2026-03; files of every other month unchanged | `make verify-month`, `evidence/verify/prod/` | met |

The first full rebuild (before the fixes in §3) took 29 min 23 s (1,763 s) under host
swap (`evidence/stages/tuned-full-under-swap.md`) and missed the target; the
first month reprocess failed safely (`evidence/stages/month-2025-11-failed.md`:
Iceberg refused a delete that would split files; fixed by delete-then-append
on the marts).

## 6. The single-machine alternative, actually run

DuckDB 1.4.1 running the same algorithm (`bench/duckdb_pipeline.py`), wrapped
in the same probe. Full table and observations:
`evidence/baseline/single_machine.md`.

| box | DuckDB limit | result |
|---|---|---|
| laptop 2 CPU / 2 GB | 1.5 GB, 1 GB | OOM-killed in 8–9 s |
| Spark box 4 CPU / 6 GB | 5 GB | did not finish: grew to 6.2 GB resident (over its own limit), then paged without progress (58 M major faults); stopped at 854 s |
| Spark box 4 CPU / 6 GB | 3 GB | same: 6.2 GB within 15 s, ~68,000 major faults/s, spill stalled; stopped at ~6 min |

Conclusion (ADR-001): on this data the limit is not CPU but one process's
memory for 108 M distinct keys and 9,226 readers. Spark's per-task memory
bound is what lets the same box finish.

## 7. Three times the volume

Measured with `bench/scale_test.py` (rows replicated in flight with distinct
ids; no 3x copy stored). A full 3x rebuild could not be run: it needs ~25 GB of
free disk and the lab machine has 15–17 GB. Evidence: `evidence/scale/scale_test.jsonl`.

| measured | 1x | 3x | 3x / 1x |
|---|---:|---:|---:|
| events phase, month 2025-11 (7.2 M raw rows) | 71.5 s | 159.1 s | 2.23 |
| key scan, full history (108 M raw rows) | 418.0 s | 958.1 s | 2.29 |
| duplicate ids found | 429,929 | 1,289,787 | 3.00 (exact) |

| estimate (not measured end to end) | at 3x | target | |
|---|---:|---:|---|
| full rebuild | 42–55 min | 20 min | missed on this box |
| one month | 4.5–5.5 min | 3 min | missed on this box |

Neither 3x run came near the memory limit; they are slower, not failing.
ADR-001 sets out what that means for buying hardware.

## 8. Table maintenance: compaction, snapshot expiry, orphan clean-up

| | |
|---|---|
| Command | `make maintain` (`jobs/maintenance.py`): per published table, drop the staging branch if its snapshot is already published, compact small files (`rewrite_data_files`, target 128 MB), expire snapshots (older than `--retain-days 7`, keeping the last `--retain-last 10` and every tagged snapshot), remove orphan files |
| Evidence | `evidence/maintenance/prod/*.json` (before/after per table), `evidence/logs/maintenance_final.log` |

**Run 1, the morning after the first rebuild** (`maintenance-20261212T072601Z-43217f`,
the policy at its first real test): the events table's staging branch still
pinned the pre-rebuild files, so expiry could not remove them. With the branch
dropped (it was already published) expiry removed 54 data files:

| events | before | after |
|---|---:|---:|
| snapshots | 2 | 1 |
| files on disk (data + metadata) | 101 | 47 |
| bytes on disk | 3.26 GB | **1.66 GB** |

**Run 2, end of day** (`maintenance-20261212T113133Z-3496dc`, 110 s), after a
full rebuild, six month reprocesses and five migrations had each committed new
snapshots:

| table | data files before -> after | files < 16 MB | what compaction did |
|---|---|---|---|
| finance_corrections | 64 -> **1** | 64 -> 1 | the MERGE left one tiny file per shuffle partition |
| events | 30 -> 26 | 3 -> 2 | 7 small files left by month reprocesses rewritten into 3 (avg 59 -> 68 MB) |
| hourly_activity | 6 -> 3 | 6 -> 3 | the month reprocesses' delete-then-append pieces merged |
| daily_category_activity | 6 -> 3 | 6 -> 3 | same |
| promo_baseline_days | 4 -> 1 | 4 -> 1 | |
| order_lines | 24 -> 24 | 24 -> 24 | nothing to do: one ~4.7 MB file per month, and compaction never merges across partitions; small by nature (ADR-002) |

Expiry removed nothing in run 2, and that is the policy working, not
failing: every snapshot was younger than 7 days, and those are what the
runbook's rollback and Adwoa's time travel rely on. The cost is visible: the
events table held 5.6–5.9 GB on disk for 1.7 GB of live data, because a full
rebuild and six month reprocesses each kept their replaced files reachable.
Seven days later the same command frees them, as run 1 showed. Finance's
before/after tags are retained for 10 years whatever expiry does. One commit
(daily_category_activity) hit "stale table metadata" and was retried
automatically by Iceberg and succeeded.

Bench tables (the tuning ladder's `bench_*` namespaces, 1.4 GB) were dropped
with their files after the measurements; production tables were not touched.
