# Single-machine alternative: DuckDB 1.4.1, same algorithm as the Spark pipeline

`bench/duckdb_pipeline.py` does what the Spark build does (explicit casts per
source, keyed duplicate removal, first-arriving copy wins, curated Parquet out,
promotion figures), run by the (since removed) single-machine shell script under `bench/mem_probe.py`.
Measured on the `cohort_1` history, 2026-12-14. Machine-readable rows:
`single_machine.jsonl`. Logs: `evidence/logs/duckdb_*.log`.

| # | box (limits) | DuckDB memory_limit / threads | dedupe | result | time | evidence |
|---|---|---|---|---|---|---|
| 1 | laptop (2 CPU / 2 GB) | 1 GB / 2 | keyed (narrow GROUP BY event_id) | OOM-killed by the kernel (exit 137); process at 2.03 GiB | 13.3 s | jsonl row 1, `duckdb_laptop_1x_1gb.log` |
| 2 | laptop (2 CPU / 2 GB) | 1.5 GB / 2 | keyed | OOM-killed by the kernel (exit 137); process at 2.03 GiB | 13.8 s | jsonl row 2, `duckdb_laptop_1x.log` |
| 3 | Spark box (4 CPU / 6 GB) | 5 GB / 4 | keyed | OOM-killed by the kernel (exit 137); process at 5.83 GiB resident, 6.00 GiB cgroup | 16.5 s | jsonl row 3, `duckdb_spark_1x.log` |
| 4 | Spark box (4 CPU / 6 GB) | 3 GB / 4 | keyed | **took the whole container down** (Docker: `OOMKilled=true`, exit 137, container stopped 27 s after the run started); no probe row because the probe died with the container | ~27 s | `duckdb_spark_1x_3GB.log`, `docker inspect` at 15:01 UTC |

What the runs showed:

* On both boxes the DuckDB process grows to the box's whole memory limit within
  seconds, **whatever `memory_limit` says** (1 GB or 1.5 GB on the laptop, 5 GB
  or 3 GB on the Spark box): the excess is memory DuckDB does not account to
  its buffer manager (Parquet readers over ~9,200 input files with
  `filename=true`, string heap of 108 M distinct ids).
* On the Spark box the earlier history showed a different symptom of the same
  cause: the 5 GB run sat at the limit paging (58 M major faults) and was
  stopped by hand at 854 s. On `cohort_1` the kernel killed it at 16.5 s
  instead, and the 3 GB run was bad enough to stop the container. Which of the
  two happens depends on how the kernel treats the page cache at the moment the
  limit is hit; neither run finishes, which is the finding.
* Spark on the same box, same data, same algorithm finished the whole rebuild
  in 18 min 4 s (`evidence/runs/prod/rebuild-20261214T122726Z-731b6d.json`,
  `evidence/stages/tuned-full-v3.md`) because its memory is bounded per task and
  every shuffle and sort spills in bounded pieces (events phase: 28 GB spilled
  in memory, 2.7 GB to disk).

Not repeated: the first attempt, which used a window (ROW_NUMBER over full rows)
instead of the keyed duplicate removal. On the earlier history it filled its
8 GB spill cap at 86 s on the laptop; the script no longer exposes that option.
Not tried, and why: a 3x run of DuckDB (it does not finish 1x); hashing
`event_id` to 64 bits to shrink the key (changes the semantics: collisions would
silently drop real events, which ADR-003 rules out).
