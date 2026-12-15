### kk-rebuild `local-1797255311337` (tuning-1-default): 322 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 49 | 704 | 46 | 1 | 70 | 70 | 0 | 0 |
| reconcile_and_quality_gate | 23 | 128 | 12 | 4 | 8 | 8 | 0 | 0 |
| finance_corrections | 26 | 1444 | 18 | 2 | 33 | 33 | 0 | 0 |
| order_lines | 10 | 36 | 22 | 69 | 76 | 76 | 0 | 0 |
| events | 14 | 9815 | 194 | 65 | 1,234 | 1,234 | 0 | 0 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 4 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 38 | events | parquet at NativeMethodAccessorImpl.java:0 | 9192 | 61 | 0 | 0 | 0 | 0 | 0.0 / 65.0 | - | 0.04 |
| 41 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 293 | 50 | 23 | 242 | 0 | 0 | 277.0 / 15187.0 | 54.8 | 0.97 |
| 51 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 293 | 44 | 23 | 992 | 0 | 0 | 157.0 / 11800.0 | 75.2 | 0.99 |
| 53 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 31 | 0 | 0 | 992 | 0 | 29135.0 / 29980.0 | 1.0 | 0.96 |
| 59 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 7 | 7 | 0 | 0 | 0 | 0 | 3637.0 / 6522.0 | 1.8 | 0.95 |
| 62 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 7 | 0 | 39 | 37 | 0 | 7174.0 / 7247.0 | 1.0 | 0.98 |
| 43 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 5 | 7 | 0 | 0 | 242 | 0 | 6508.0 / 6745.0 | 1.0 | 0.98 |
| 177 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 6 | 0 | 32 | 0 | 0 | 4422.0 / 4760.0 | 1.1 | 0.86 |
| 174 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 5 | 0 | 1 | 0 | 0 | 281.0 / 283.0 | 1.0 | 0.05 |
| 173 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 200 | 5 | 0 | 0 | 0 | 0 | 1.0 / 45.0 | 45.0 | 0.02 |
| 171 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 12 | 5 | 0 | 3 | 0 | 0 | 1078.0 / 2602.0 | 2.4 | 0.94 |
| 65 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 4 | 0 | 0 | 39 | 0 | 3201.0 / 3392.0 | 1.1 | 0.92 |
