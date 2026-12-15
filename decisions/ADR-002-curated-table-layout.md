# ADR-002: Layout of the curated tables (partitioning, file size, compression, order)

* Status: accepted (revised once by measurement: see "History")
* Date: 2026-12-12
* Deciders: data engineer (author)
* Related: data_findings.md F-07, F-15; ADR-004 (uneven work); migrations M001, M003;
  evidence/layout/layout_experiments.{md,json}; runtime_report.md

## Context

Who reads the tables, and how:

| Reader | Typical question | Shape |
|---|---|---|
| Promotion mart (every run) | one category, one 2–24 h window, and the same window on ~10 ordinary days | many narrow time slices |
| Adwoa (after the requirement change) | "the last 90 days, by day and category" | a quarter of a year, grouped |
| A single-month reprocess | replace exactly one month | write, then reconcile one month |
| Module 5B (live pipeline) | append recent days, read recent days | narrow, recent |

Volume: 107.5 M curated events (~1.7 GB as zstd Parquet), 5.1 M order lines
(~0.11 GB). Raw clickstream arrives as 9,229 files, 8,843 of them 34 KB
micro-batches (F-15); the layout experiments below ran on this history
(`cohort_1`), in two batches (see below).

## Decision

| Table | Partitioning | Target file | Compression | Order within files | Write distribution |
|---|---|---|---|---|---|
| `curated.events` | `months(event_ts)` | 128 MB | zstd level 3 | none | hash by partition |
| `curated.order_lines` | `months(order_ts)` | 128 MB | zstd level 3 | `order_date, category` | hash by partition |
| `curated.quarantine` | `source, period_month` | 128 MB | zstd | none | hash |
| `marts.hourly_activity`, `marts.daily_category_activity` | `years(...)` | 128 MB | zstd | none | hash |
| reference, `marts.promo_*`, `audit.*` | none | | zstd | | |

Plus: Parquet row groups of 32 MB on events (more min/max statistics per
file), Iceberg format v2, copy-on-write for deletes, updates and merges (readers
never merge delete files), metadata metrics truncated to 16 characters, and
maintenance (`make maintain`) bin-packs anything under target after month
reprocesses.

The **daily marts** are the answer to "last 90 days by day and category"
(M001): 3,655 rows for two years, read in well under a second. The large
tables stay monthly.

## Evidence

`make layout-experiments` copies the last six months of curated events (31.6 M
rows) into throw-away Iceberg tables, one layout at a time, and runs three
real query shapes, 3 times each after a warm-up, on the pinned Spark container.
Bytes and files come from Iceberg's own scan metrics. One session ran out of
memory in the 6 GB container when all eight layouts ran in a row (killed twice,
at the gzip variant), so the script now takes `--only` and the results come from
two batches in fresh sessions: raw exports and the first three layouts, then the
other four. Query times are compared inside a batch; bytes and files are not
affected by this.

| Layout | Files | MB | Write s | 90 days by day x category | One 2-h flash window | Full scan |
|---|---:|---:|---:|---|---|---|
| raw exports, as delivered | 186 | 538 | n/a | 3.52 s, 538 MB, 186 files | 0.63 s, 538 MB | 3.12 s |
| **monthly, zstd, unsorted (chosen)** | 7 | 531 | **104** | 2.42 s, 275 MB, 4 files | 0.51 s, 83 MB, 1 file | 1.23 s |
| monthly, zstd, sorted (v1) | 12 | 499 | 177 | 1.72 s, 258 MB, 7 files | 0.36 s, 79 MB | 1.16 s |
| daily, zstd, sorted | 189 | 476 | 188 | 1.79 s, 242 MB, 94 files | **0.22 s, 4 MB** | 1.38 s |
| daily, zstd, unsorted, 8 MB target | 186 | 491 | 113 | 2.66 s, 249 MB, 93 files | 0.21 s, 4 MB | 1.81 s |
| unpartitioned, zstd, sorted | 6 | 504 | 150 | 1.66 s, 315 MB | 0.33 s, 94 MB | 0.90 s |
| monthly, snappy, sorted | 13 | **695** | 163 | 1.96 s, 361 MB | 0.31 s, 99 MB | 1.10 s |
| monthly, gzip, sorted | 12 | 493 | **187** | 2.02 s, 255 MB | 0.37 s, 78 MB | 1.03 s |

What the numbers say:

1. **Curating at all is the big win.** Against the raw exports, every curated
   layout is 1.3–2.1x faster on the 90-day question and 1.7–3.5x on the full
   scan, and the flash-window query reads 83 MB or less instead of
   538 MB (the raw files are organised by arrival, not by event time, so
   nothing can be skipped).
2. **Daily partitions do not help the 90-day question.** It needs ~16 M of
   the 31.6 M rows whatever the layout; daily reads 94 files instead of 7 and
   is no faster (1.79 s vs 1.72 s), and the full scan is 19 % slower
   (189 small files). Daily only wins the two-hour window, which is already
   0.4 s, and is answered from the hourly mart anyway.
3. **zstd over snappy:** 28 % fewer bytes (499 vs 695 MB) at about the same speed;
   gzip is no smaller and writes 6 % slower.
4. **No sort for events:** the local sort cost 70 % more write time (177 s vs
   104 s on the sample; on the full rebuild it was the 460 s, 3.3 GB-spilling
   write stage, ADR-004) and bought nothing measurable: the flash query scans
   the same 4.9 M rows sorted or not, because a 32 MB row group spans about
   ten days, so min/max statistics cannot skip within a month. Order lines
   keep their sort: 5 M rows, negligible cost. The unsorted layout is slower on
   the 90-day query in this run (2.42 s vs 1.72 s), but it ran in the second
   batch, where every layout was slower (snappy 1.96 s here, gzip 2.02 s, against
   1.41 s and 1.36 s on the earlier history), so that gap is not evidence that
   sorting helps; the bytes read (275 vs 258 MB) are the stable measure, and the
   difference is 6 %.
5. **Monthly fits the operations:** a single-month reprocess replaces exactly
   the files of one partition, so the other months' files are provably the
   same objects afterwards (`make verify-month`, evidence/verify/).

At three times the volume (ADR-001) monthly files reach ~190 MB of events per
month: still a handful of files at the 128 MB target, so the decision holds.

## History

v1 (first build) used `WRITE ORDERED BY event_date, category, event_type`.
Two things changed it, both found by measurement:

* the Spark UI of the first timed rebuild showed two extra full scans of the
  raw input before the write. `WRITE ORDERED BY` silently switches an
  Iceberg table to **range** distribution, whose partitioner samples its input
  first, overriding our `hash` property. Fixed by migration M003 (`WRITE
  UNORDERED` + `write.distribution-mode=hash` for events, `WRITE DISTRIBUTED BY
  PARTITION LOCALLY ORDERED BY` for order lines);
* the experiments above showed the sort itself was not paying for itself.

M001 was first written to evolve both tables to daily partitions for the
recent 90 days. The experiments rejected it before it reached production
(only the throw-away dev environment ran it, and was rebuilt). A further reason:
Iceberg writes every new file with the *current* spec, so every later rebuild
would have laid all two years out by day (~730 partitions of 2.5 MB), not
just the recent quarter.

## Consequences

* Two years of events = ~30 files. File count stays bounded by months, not by
  how often data arrives; maintenance compacts what month reprocesses leave.
* Narrow time-window questions read the hourly mart (90 k rows), not events.
* If 5B later needs sub-day pruning on fresh data, the place for it is a
  separate recent-data table or the hourly mart, not daily partitions on two
  years of history.

## Alternatives rejected

| Alternative | Why not |
|---|---|
| Daily partitions (all or recent) | measured above: no gain for the 90-day query, 13x files, slower scans; Iceberg would apply it to every rebuild |
| Partition by category too | 4 categories x 25 months of ~16 MB files; category filters are cheap within a month file and every promotion is one category, already answered by the mart |
| Snappy (Spark's default) | 39 % more bytes for no speed gain |
| Sorted writes for events | +70 % write time, no pruning at this file and row-group size |
| Merge-on-read deletes | readers (Adwoa's SQL, 5B) would merge delete files; corrections touch one file per month anyway |
