### kk-rebuild `local-1797258493173` (tuning-6-tuned-range-write): 0 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 48 | 283 | 59 | 1 | 23 | 23 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 93 | 18 | 4 | 6 | 6 | 0 | 0 |
| finance_corrections | 21 | 42 | 6 | 1 | 5 | 5 | 0 | 0 |
| order_lines | 10 | 31 | 25 | 69 | 36 | 36 | 0 | 0 |
| events | 15 | 275 | 219 | 90 | 574 | 574 | 2,550 | 210 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 3 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 66 | 23 | 164 | 0 | 0 | 1392.0 / 40683.0 | 29.2 | 0.98 |
| 54 | events | overwrite at NativeMethodAccessorImpl.java:0 | 4 | 46 | 0 | 0 | 410 | 210 | 44745.0 / 45668.0 | 1.0 | 0.98 |
| 50 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 42 | 23 | 0 | 0 | 0 | 633.0 / 25803.0 | 40.8 | 0.99 |
| 52 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 37 | 23 | 410 | 0 | 0 | 704.0 / 23498.0 | 33.4 | 0.99 |
| 51 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 9 | 18 | 1 | 0 | 0 | 0 | 6294.0 / 12689.0 | 2.0 | 0.90 |
| 60 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 8 | 9 | 0 | 0 | 0 | 0 | 4361.0 / 6085.0 | 1.4 | 0.97 |
| 148 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 8 | 0 | 14 | 0 | 0 | 4994.0 / 5784.0 | 1.2 | 0.82 |
| 63 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 7 | 0 | 17 | 19 | 0 | 7095.0 / 7095.0 | 1.0 | 0.25 |
| 42 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 4 | 7 | 0 | 0 | 164 | 0 | 6470.0 / 6975.0 | 1.1 | 0.93 |
| 108 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:197 | 12 | 6 | 0 | 0 | 0 | 0 | 1405.0 / 4703.0 | 3.3 | 0.94 |
| 66 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 1 | 6 | 0 | 0 | 17 | 0 | 5874.0 / 5874.0 | 1.0 | 0.25 |
| 150 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 6 | 0 | 0 | 1 | 0 | 853.0 / 853.0 | 1.0 | 0.04 |
