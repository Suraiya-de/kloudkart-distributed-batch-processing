### kk-rebuild `local-1797259207116` (tuning-7-tuned-again): 249 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 48 | 284 | 55 | 1 | 23 | 23 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 97 | 12 | 4 | 6 | 6 | 0 | 0 |
| finance_corrections | 21 | 42 | 5 | 1 | 5 | 5 | 0 | 0 |
| order_lines | 10 | 32 | 21 | 69 | 36 | 36 | 0 | 0 |
| events | 13 | 189 | 123 | 66 | 576 | 576 | 0 | 0 |
| reference | 4 | 4 | 2 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 1 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 4 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 47 | 23 | 164 | 0 | 0 | 906.0 / 25363.0 | 28.0 | 0.98 |
| 50 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 38 | 23 | 412 | 0 | 0 | 555.0 / 24192.0 | 43.6 | 0.99 |
| 52 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 32 | 0 | 0 | 412 | 0 | 27977.0 / 28545.0 | 1.0 | 0.91 |
| 58 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 8 | 8 | 0 | 0 | 0 | 0 | 4186.0 / 5355.0 | 1.3 | 0.97 |
| 142 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 13 | 6 | 0 | 1 | 0 | 0 | 1200.0 / 3723.0 | 3.1 | 0.90 |
| 146 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 6 | 0 | 14 | 0 | 0 | 3805.0 / 4300.0 | 1.1 | 0.81 |
| 145 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 6 | 0 | 0 | 0 | 0 | 205.0 / 217.0 | 1.1 | 0.03 |
| 144 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 6 | 0 | 0 | 0 | 0 | 2.0 / 38.0 | 19.0 | 0.01 |
| 61 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 6 | 0 | 17 | 19 | 0 | 5689.0 / 5689.0 | 1.0 | 0.25 |
| 42 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 4 | 5 | 0 | 0 | 164 | 0 | 4715.0 / 5052.0 | 1.1 | 0.93 |
| 148 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 4 | 0 | 0 | 1 | 0 | 600.0 / 600.0 | 1.0 | 0.03 |
| 64 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 1 | 4 | 0 | 0 | 17 | 0 | 3852.0 / 3852.0 | 1.0 | 0.25 |
