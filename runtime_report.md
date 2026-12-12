# Runtime report: Kloud Kart history

Every number below was taken inside the provided containers with their pinned
limits (Spark: 4 CPU / 6 GB; laptop: 2 CPU / 2 GB), read back from files under
`evidence/` that the run itself wrote. No limit was raised for any measurement.
The resources folder ships no measurement template, so every measurement uses
the same fields: **what ran, on what data, under which limits, the command that
reproduces it, the result, and the evidence file**.

<!-- SECTIONS -->

## 1. The analyst's Pandas script on the laptop

| | |
|---|---|
| What ran | `resources/analyst_promo_report.py`, unmodified |
| Where | compose service `pandas` (profile `baseline`): 2 CPU, 2 GB, no swap inside the limit |
| Data | the same cohort (`Suraiya-26`) generated at 1 %, 2 % (`dev`), 3 %, 5 %, 10 % and 100 % (`bench/generate_scales.sh`) |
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
