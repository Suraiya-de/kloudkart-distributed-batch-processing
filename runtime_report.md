# Runtime report: Kloud Kart history

Every number below was taken inside the provided containers with their pinned
limits (Spark: 4 CPU / 6 GB; laptop: 2 CPU / 2 GB), read back from files under
`evidence/` that the run itself wrote. No limit was raised for any measurement.
The resources folder ships no measurement template, so every measurement uses
the same fields: **what ran, on what data, under which limits, the command that
reproduces it, the result, and the evidence file**.

**Which data.** The published history is `cohort_1` (107,923,388 events in 9,229
files, 5,310,290 order lines). Everything in §1 to §7 was measured again on
`cohort_1` on 14–15 December 2026. Three things are carried over from the first
generated history (107,972,662 events in 9,226 files; same generator, within
0.1 % of the size, different cohort name, so not the same bytes), and each is
labelled where it appears: the §3b figures that need a full-history run of an
abandoned design (window dedupe, range write, the first build under host swap),
the earlier DuckDB symptoms quoted for comparison in §6, and all of §8 (table
maintenance), which was not re-run because it expires snapshots on the
production tables.

| § | Measurement | Verdict |
|---|---|---|
| 1 | Pandas script on the 2 GB laptop | fails at 3 % of the history; survives 2 % at 1.45 GiB |
| 2 | The full rebuild in Spark, with stage evidence | 18 min 4 s (job, `cohort_1`), all rows reconciled |
| 3 | Tuning: partitions, shuffle, adaptive execution, dedupe, write distribution | 330 -> 237 s on a 10 % sample; 29.4 -> 18.1 min full |
| 4 | File layout: partitioning, file size, compression, sort | monthly, zstd, ~60 MB files, unsorted |
| 5 | The targets: 20 min full, 3 min one month | full met (18 min 4 s); month **narrowly missed** (best 185 s, median 201 s) |
| 6 | Single-machine alternative (DuckDB) | does not finish on either box |
| 7 | Three times the volume | both targets missed on this box (estimated from measured 3x scaling: 2.2x for a month, 2.9x for the key scan) |
| 8 | Table maintenance: compaction, expiry, orphans | events 3.26 -> 1.66 GB on disk; 64 -> 1 files for corrections (earlier history, not re-run) |


## 1. The analyst's Pandas script on the laptop

| | |
|---|---|
| What ran | `resources/analyst_promo_report.py`, unmodified |
| Where | compose service `pandas` (profile `baseline`): 2 CPU, 2 GB, no swap inside the limit |
| Data | the same cohort (`cohort_1`) generated at 1 %, 2 % (`dev`), 3 %, 5 %, 10 % and 100 % (`kk generate-scales`) |
| Probe | `bench/mem_probe.py`: kernel cgroup peak (`memory.peak`), sampled cgroup memory every 0.75 s, peak RSS of the child, OOM-kill flag |
| Command | `kk pandas-baseline` |
| Evidence | `evidence/baseline/pandas.jsonl`, `evidence/logs/pandas_baseline.log`, `evidence/baseline/report_*.csv` |

| scale | events | order lines | result | wall s | peak memory (cgroup) | peak RSS |
|---|---:|---:|---|---:|---:|---:|
| 1 % | 1,074,825 | 53,288 | finished, 74 promotions | 38.9 | 0.81 GiB | 0.80 GiB |
| 2 % (`dev`) | 2,165,073 | 106,023 | finished, 74 promotions | 39.3 | 1.45 GiB | 1.36 GiB |
| 3 % | ~3.2 M | ~160 k | **killed by the kernel (OOM, exit 137)** | 43.1 | 2.00 GiB (limit) | 1.98 GiB |
| 5 % | ~5.4 M | ~266 k | **OOM-killed** | 44.4 | 2.00 GiB | 2.02 GiB |
| 10 % | ~10.8 M | ~532 k | **OOM-killed** | 40.4 | 2.00 GiB | 2.05 GiB |
| 100 % | 107,923,388 | 5,310,290 | **OOM-killed while still reading files** | 38.1 | 2.00 GiB | 2.06 GiB |

**Largest scale it survives: 2 % of the history** (2.17 M events). At 3 % it is
killed. Every fact below is visible in the probe's memory timeline:

* **Where it dies.** For 1–10 % the first ~18–30 s read ~9,200 files one by one into
  a Python list of DataFrames (memory stays under 0.35 GiB; 0.15–0.22 GiB at
  10 s). Then `pd.concat` builds one frame from them while the list is still
  alive, and the `merge` with the catalogue makes a second full copy with one
  more column: at 3 % memory jumps from 0.3 to 1.7 GiB in ten seconds (30.3 s to
  39.8 s) and the kernel kills the process at the 2 GiB line. At full scale it
  never gets that far: the list of ~9,229 per-file frames alone passes 1.1 GiB at
  20 s and 2 GiB at 37 s.
* **Why.** The script holds every event, every column, in memory at once,
  and holds it two or three times over at the peaks (list + concatenated frame +
  merged frame). String ids (`event_id`, `session_id`, `order_id`) are Python
  objects: ~60–80 bytes each instead of the 8–16 bytes they take in Parquet.
  The peak cost is ~600 MiB per million events (slope between the 1 % and 2 %
  runs), so the full history would need **~63 GiB** of memory to finish:
  32x what the laptop has. It is not a matter of a bigger laptop.
* **What that means for the decision.** Re-writing the script to read only the
  needed columns would move the line (maybe to 10 %), not remove it: any design
  that materialises the whole history in one process's memory fails. A design
  that streams through the data in bounded memory is required; section 2 (one
  machine, distributed engine) and section 6 (one machine, single-process
  columnar engine) are the two candidates measured.

## 2. The same job in Spark, with stage evidence

| | |
|---|---|
| What ran | `kk rebuild` (jobs/rebuild.py): every source read with its explicit schema, validated, de-duplicated, corrected, reconciled, marts built, published |
| Where | `kloudkart-spark-1`: Spark 4.1.2 `local[4]`, 4 CPU / 6 GB, profile `tuned` (`kloudkart/spark/`) |
| Run | `rebuild-20261214T122726Z-731b6d`, app `local-1797251238426`, 2026-12-14, `cohort_1` |
| Evidence | `evidence/runs/prod/rebuild-20261214T122726Z-731b6d.json` (phases, facts); `evidence/stages/tuned-full-v3.{md,json}` (history-server REST API: every stage's tasks, shuffle, spill, task-time spread) |

| phase | s | what dominates (stage evidence) |
|---|---:|---|
| events | 801 | 108 M rows decoded once by the key scan (stage 40: 264 s, 1.6 GB shuffle, 1.1 GB spill), then again for the write (stage 50: 208 s map side, 4.5 GB shuffle; stage 52: 234 s write, no spill) |
| order_lines | 97 | 5.3 M lines, 1.5 GB spilled in memory, 87 MB to disk |
| finance_corrections | 25 | MERGE of 1,884 corrections into staging |
| reconcile_and_quality_gate | 56 | row accounting against Parquet footers + the error-severity quality checks (`kloudkart/dq/`) |
| marts | 90 | hourly mart (90 k rows) from events and lines; promotion figures from the hourly mart |
| other (sources, reference, publish) | 14 | |
| **total** | **1,084** | min free disk during the run 985.93 GB (the earlier run had 12.34 GB; different host disk) |

Why Spark finishes where Pandas cannot: no step holds the history in memory.
The key scan's 12.9 GB of aggregation state was spilled in bounded pieces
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
(10.8 M events, but all ~9,200 clickstream files + 25 order files, so per-file
costs are at full scale) under one profile at a time, each step its own Spark application with a
stage report from the history server. **The full-scale fixes:** the two
changes found in the stage evidence of the first full rebuild, measured on the
whole history.

| | |
|---|---|
| Command | `kk tuning-ladder` (one `jobs/rebuild.py --profile <name>` per step; profiles in `kloudkart/spark/`; `bench` tables, so production tables are never touched) |
| Where | Spark box, 4 CPU / 6 GB, one step at a time, nothing else running |
| Evidence | `evidence/tuning/ladder.jsonl` (wall time, app id per step), `evidence/stages/tuning-<step>.{md,json}` (stages, tasks, shuffle, spill, skew) |

### 3a. Partitions, shuffle and adaptive execution (10 % sample)

| step | change from the step above | wall s | tasks | shuffle written MB | spill to disk MB | events phase s | marts phase s (tasks) |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 | Spark 4.1 defaults (adaptive execution already on) | 330 | 12,175 | 1,421 | 0 | 194 | 46 (704) |
| 2 | adaptive execution **off** | 350 | 18,481 | 1,454 | 0 | 189 | 78 (3,672) |
| 3 | still off, shuffle partitions 200 -> 48 | 294 | 12,081 | 1,420 | 0 | 169 | 52 (937) |
| 4 | **production profile `tuned`**: adaptive on, 64 partitions coalesced to 128 MB, small files packed into one read task (1 MB open cost), driver-side file listing, zstd shuffle files, 75 % of heap for execution | **237** | **692** | **645** | 0 | **127** | 54 (284) |
| 7 | step 4 repeated at the end (noise check) | 255 | 692 | 645 | 0 | 123 | 55 (284) |

What moved the time:

* **Adaptive execution matters most on the small stages.** Turning it off
  (step 2) adds 20 s overall and 32 s in the marts (46 s -> 78 s): without it every
  small aggregation runs 200 tasks of a few kilobytes each. Fixing the
  partition count by hand (step 3) recovers part of that; adaptive coalescing
  does it per stage without a guess.
* **Tasks, not data, were the cost at this scale.** Defaults ran 12,175 tasks
  for 10.8 M events: 9,815 in the events phase, because Spark listed the
  ~9,200 files with a distributed job (one task per file) and packed only a few
  micro-batch files into each read task (4 MB default open cost). With
  driver-side listing and a 1 MB open cost the events phase runs 189 tasks and
  takes 127 s instead of 194 s.
* **zstd for shuffle files** halves the bytes the shuffle writes to the
  laptop disk (1,421 -> 645 MB here; 6.9 GB written in the full rebuild), which is what the disk guard watches.
* Run-to-run noise: steps 4 and 7 are the same profile, 237 s and 255 s:
  differences under ~8 % are not evidence.

### 3b. The two full-scale fixes (whole history)

| change | before | after | evidence |
|---|---|---|---|
| **Duplicate removal on narrow keys** instead of a window over full rows (ADR-003): one aggregate over (event id, hash of the payload, file order) finds the 429,495 duplicated ids and accounts for every row in the same pass; the write keeps the first copy with a broadcast join | window: 10.7 GB shuffled, 69 GB spilled (live snapshot of the first build, earlier history; not repeated) | key scan: 1.6 GB shuffled, 1.1 GB spilled to disk | `evidence/stages/v1-window-dedupe-full-live-*.json`, `tuned-full-v3.md` stage 40 |
| same, on the 10 % ladder sample | step 5: 335 s, 1,063 MB shuffled, 706 MB to disk | step 4/7: 237–255 s, 645 MB, 0 MB | `tuning-5-tuned-window-dedupe.md` |
| **Hash write distribution** instead of range (migration M003; ADR-004): range sampling re-read all raw files twice and its write spilled | v1: sampling stages 163 s + 126 s, write stage 460 s with 3.3 GB spill (earlier history; not repeated) | v2: no sampling stages, write stage 234 s, no spill | `tuned-full-under-swap.md` vs `tuned-full-v3.md` |
| same, on the 10 % ladder sample | step 6: 364 s, 211 MB to disk | step 7: 255 s, 0 MB | `tuning-6-tuned-range-write.md` |
| **Both together, full rebuild** | 1,763 s (29 min 23 s; host swapping, so partly inflated; earlier history) | **1,084 s (18 min 4 s)** | `evidence/runs/prod/rebuild-*` |

Settings tried and not kept: daily partitions and sorted files (§4, ADR-002);
a smaller `maxPartitionBytes` to even out input splits (ADR-004: the big
stages already keep all four cores busy, so it would add tasks and gain nothing).

## 4. File layout experiments

Full write-up and decision: `decisions/ADR-002-curated-table-layout.md`.
Script: `kk layout-experiments` (`bench/layout_experiments.py`). Data: the
last 6 months of curated events (31.6 M rows) copied into throw-away tables;
three queries in the shape of real questions, each run once to warm up and
three times measured (median); bytes and files from Iceberg's scan metrics.
Evidence: `evidence/layout/layout_experiments.{md,json}`.

| layout | files | MB | write s | Adwoa 90 days: s / MB read / files | flash 2 h: s / MB read | full scan s |
|---|---:|---:|---:|---|---|---:|
| raw exports as they arrived | 186 | 538 | - | 3.52 / 538 / 186 | 0.63 / 538 | 3.12 |
| **monthly, zstd, unsorted (chosen)** | 7 | 531 | **104** | 2.42 / 275 / 4 | 0.51 / 83 | 1.23 |
| monthly, zstd, sorted | 12 | 499 | 177 | 1.72 / 258 / 7 | 0.36 / 79 | 1.16 |
| daily, zstd, sorted | 189 | 476 | 188 | 1.79 / 242 / 94 | 0.22 / 4 | 1.38 |
| daily, 8 MB files (un-compacted daily writes) | 186 | 491 | 113 | 2.66 / 249 / 93 | 0.21 / 4 | 1.81 |
| unpartitioned, sorted | 6 | 504 | 150 | 1.66 / 315 / 4 | 0.33 / 94 | 0.90 |
| monthly, snappy | 13 | 695 | 163 | 1.96 / 361 / 7 | 0.31 / 99 | 1.10 |
| monthly, gzip | 12 | 493 | 187 | 2.02 / 255 / 7 | 0.37 / 78 | 1.03 |

What the numbers say: zstd is 28 % smaller than snappy for about the same speed;
daily partitions read 13x more files for no gain on Adwoa's 90-day question
(they win only the 2-hour flash query, already 0.4 s); sorting inside files
costs 70 % more write time and buys 6 % fewer bytes on the 90-day query, nothing
on the flash query; the raw exports are 1.3–3.5x slower to query than any curated
layout. The eight layouts ran in two batches (one session ran out of memory on
all eight; `--only` in the script): query seconds are comparable inside a batch,
not across (the second batch, from `months_zstd_unsorted` on, ran slower
throughout), so read bytes and file counts, which do not depend on the batch,
more than seconds.

## 5. Did the targets hold?

| target | measured | runs | verdict |
|---|---|---|---|
| full rebuild < 20 min | **18 min 4 s** job time (`cohort_1`) | `rebuild-20261214T122726Z-731b6d` | met, 1 min 56 s to spare |
| one month < 3 min, other months untouched | **185–229 s** in 8 of 9 runs (median 201 s), one outlier at 311 s (`cohort_1`, quiet machine; 2025-11 x4, 2026-02 x2, 2026-03 x3, the last three being the verification runs). The earlier history ran 152–169 s. | `evidence/runs/prod/reprocess_month-20261215T*` (the earlier history ran 152–169 s; those records are not kept) | **missed, narrowly** (best 185 s) |
| month = full rebuild for that month | identical row-for-row for 2025-11, 2026-02, 2026-03 (re-verified on `cohort_1`); files of every other month unchanged | `kk verify-month`, `evidence/verify/prod/` | met |

The latest published run is the first scheduled nightly rebuild (`rebuild-20261215T095135Z-4264b5`, started by Task Scheduler on the laptop). It took **1,258.5 s (20 min 59 s), about a minute over the 20-minute target**, so the full-rebuild target holds on the best run (18 min 4 s) but not on every run. Per phase, only `events` moved much (969 s against 801 s in the 18-minute run, +168 s); the other phases are within about 10 %. I did not measure why. The run was unattended, so a busy laptop is the likely cause, but that is a guess, not a finding. The consequence for operations: treat 18 to 21 minutes as the real range for a rebuild on this machine, not a fixed 18.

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
| laptop 2 CPU / 2 GB | 1.5 GB, 1 GB | OOM-killed in 13–14 s |
| Spark box 4 CPU / 6 GB | 5 GB | OOM-killed at 16.5 s: 5.83 GiB resident, over its own limit (the earlier history paged for 854 s instead) |
| Spark box 4 CPU / 6 GB | 3 GB | took the whole container down (`OOMKilled`, exit 137) within ~27 s; no probe row |

Conclusion (ADR-001): on this data the limit is not CPU but one process's
memory for 108 M distinct keys and ~9,200 readers. Spark's per-task memory
bound is what lets the same box finish.

## 7. Three times the volume

Measured with `bench/scale_test.py` (rows replicated in flight with distinct
ids; no 3x copy stored). A full 3x rebuild was not run: it needs ~25 GB of free
disk, which the lab machine lacked at first (15–17 GB); these runs had ~990 GB
free, so disk no longer blocks it, but it was left out of this pass.
Evidence: `evidence/scale/scale_test.jsonl`, `evidence/scale/host_load.log` (host CPU at the start of each run in the second stage-D pass).
The first 3x full scan was thrown away: the PC slept for ~8 hours during it (30,129 s recorded); the log of that run is not kept. The 1x scan was repeated so both full scans ran under the same quiet conditions (first 1x attempt, under load: 644 s).

| measured | 1x | 3x | 3x / 1x |
|---|---:|---:|---:|
| events phase, month 2025-11 (7.3 M raw rows) | 121.8 s | 263.3 s | 2.16 |
| key scan, full history (108 M raw rows) | 359.8 s | 1,034.4 s | 2.87 |
| duplicate ids found | 429,495 | 1,288,485 | 3.00 (exact) |

| estimate (not measured end to end) | at 3x | target | |
|---|---:|---:|---|
| full rebuild | 40–52 min (1,084 s x 2.2–2.9) | 20 min | missed on this box |
| one month | about 6 min (201 s median x phase ratios) | 3 min | missed on this box (already narrowly missed at 1x) |

Neither 3x run came near the memory limit; they are slower, not failing.
ADR-001 sets out what that means for buying hardware.

## 8. Table maintenance: compaction, snapshot expiry, orphan clean-up

| | |
|---|---|
| Command | `kk maintain` (`jobs/maintenance.py`): per published table, drop the staging branch if its snapshot is already published, compact small files (`rewrite_data_files`, target 128 MB), expire snapshots (older than `--retain-days 7`, keeping the last `--retain-last 10` and every tagged snapshot), remove orphan files |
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
