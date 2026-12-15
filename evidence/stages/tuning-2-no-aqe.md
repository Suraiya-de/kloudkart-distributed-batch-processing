### kk-rebuild `local-1797255979463` (tuning-2-no-aqe): 345 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 44 | 3672 | 78 | 1 | 98 | 98 | 0 | 0 |
| reconcile_and_quality_gate | 23 | 921 | 17 | 4 | 8 | 8 | 0 | 0 |
| finance_corrections | 22 | 2232 | 20 | 2 | 33 | 33 | 0 | 0 |
| order_lines | 9 | 818 | 22 | 34 | 81 | 81 | 0 | 0 |
| events | 14 | 10790 | 189 | 66 | 1,234 | 1,234 | 0 | 0 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 1 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 4 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 27 | events | parquet at NativeMethodAccessorImpl.java:0 | 9192 | 56 | 0 | 0 | 0 | 0 | 0.0 / 62.0 | - | 0.04 |
| 30 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 293 | 49 | 23 | 242 | 0 | 0 | 295.0 / 13012.0 | 44.1 | 0.97 |
| 38 | events | overwrite at NativeMethodAccessorImpl.java:0 | 293 | 45 | 23 | 992 | 0 | 0 | 160.0 / 11638.0 | 72.7 | 0.99 |
| 39 | events | overwrite at NativeMethodAccessorImpl.java:0 | 200 | 29 | 0 | 0 | 992 | 0 | 1.0 / 12666.0 | 12666.0 | 0.93 |
| 113 | marts | overwrite at NativeMethodAccessorImpl.java:0 | 200 | 16 | 0 | 6 | 3 | 0 | 32.0 / 132.0 | 4.1 | 0.12 |
| 109 | marts | overwrite at NativeMethodAccessorImpl.java:0 | 6 | 10 | 0 | 32 | 0 | 0 | 3681.0 / 3849.0 | 1.0 | 0.47 |
| 44 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 7 | 9 | 0 | 37 | 0 | 0 | 5651.0 / 8324.0 | 1.5 | 0.97 |
| 31 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 200 | 6 | 0 | 0 | 242 | 0 | 90.0 / 513.0 | 5.7 | 0.89 |
| 45 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 200 | 6 | 0 | 44 | 37 | 0 | 104.0 / 369.0 | 3.5 | 0.91 |
| 110 | marts | overwrite at NativeMethodAccessorImpl.java:0 | 200 | 5 | 0 | 31 | 32 | 0 | 74.0 / 338.0 | 4.6 | 0.88 |
| 141 | marts | overwrite at NativeMethodAccessorImpl.java:0 | 200 | 5 | 0 | 0 | 0 | 0 | 49.0 / 231.0 | 4.7 | 0.57 |
| 108 | marts | overwrite at NativeMethodAccessorImpl.java:0 | 12 | 4 | 0 | 3 | 0 | 0 | 1377.0 / 2231.0 | 1.6 | 0.92 |
