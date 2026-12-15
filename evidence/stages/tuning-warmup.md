### kk-rebuild `local-1797254646093` (tuning-warmup): 287 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 48 | 284 | 50 | 1 | 23 | 23 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 97 | 13 | 4 | 6 | 6 | 0 | 0 |
| finance_corrections | 21 | 42 | 6 | 1 | 5 | 5 | 0 | 0 |
| order_lines | 10 | 32 | 23 | 69 | 36 | 36 | 0 | 0 |
| events | 13 | 189 | 161 | 66 | 576 | 576 | 0 | 0 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 15 | 30 | 1 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 28 | 31 | 3 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 73 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 64 | 23 | 412 | 0 | 0 | 744.0 / 35048.0 | 47.1 | 0.99 |
| 63 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 55 | 23 | 164 | 0 | 0 | 1068.0 / 30680.0 | 28.7 | 0.98 |
| 75 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 34 | 0 | 0 | 412 | 0 | 30389.0 / 30740.0 | 1.0 | 0.92 |
| 81 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 8 | 10 | 0 | 0 | 0 | 0 | 4913.0 / 6316.0 | 1.3 | 0.94 |
| 169 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 10 | 0 | 14 | 0 | 0 | 3455.0 / 3621.0 | 1.0 | 0.48 |
| 84 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 6 | 0 | 17 | 19 | 0 | 5803.0 / 5803.0 | 1.0 | 0.25 |
| 65 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 4 | 6 | 0 | 0 | 164 | 0 | 5363.0 / 5741.0 | 1.1 | 0.93 |
| 167 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 13 | 5 | 0 | 1 | 0 | 0 | 1042.0 / 2970.0 | 2.9 | 0.87 |
| 129 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:197 | 13 | 5 | 0 | 0 | 0 | 0 | 1210.0 / 2947.0 | 2.4 | 0.95 |
| 168 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 5 | 0 | 0 | 0 | 0 | 89.0 / 107.0 | 1.2 | 0.02 |
| 87 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 1 | 4 | 0 | 0 | 17 | 0 | 4196.0 / 4196.0 | 1.0 | 0.25 |
| 171 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 4 | 0 | 0 | 1 | 0 | 512.0 / 512.0 | 1.0 | 0.04 |
