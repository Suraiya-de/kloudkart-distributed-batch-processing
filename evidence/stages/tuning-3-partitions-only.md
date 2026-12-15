### kk-rebuild `local-1797256648454` (tuning-3-partitions-only): 0 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 44 | 937 | 52 | 1 | 81 | 81 | 0 | 0 |
| reconcile_and_quality_gate | 23 | 296 | 14 | 4 | 8 | 8 | 0 | 0 |
| finance_corrections | 22 | 560 | 10 | 1 | 31 | 31 | 0 | 0 |
| order_lines | 9 | 210 | 25 | 34 | 77 | 77 | 0 | 0 |
| events | 14 | 10030 | 169 | 64 | 1,224 | 1,224 | 0 | 0 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 2 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 27 | events | parquet at NativeMethodAccessorImpl.java:0 | 9192 | 54 | 0 | 0 | 0 | 0 | 0.0 / 73.0 | - | 0.04 |
| 30 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 293 | 50 | 23 | 232 | 0 | 0 | 270.0 / 13640.0 | 50.5 | 0.97 |
| 38 | events | overwrite at NativeMethodAccessorImpl.java:0 | 293 | 32 | 23 | 993 | 0 | 0 | 117.0 / 9857.0 | 84.2 | 0.99 |
| 39 | events | overwrite at NativeMethodAccessorImpl.java:0 | 48 | 29 | 0 | 0 | 993 | 0 | 2.0 / 13921.0 | 6960.5 | 0.94 |
| 109 | marts | overwrite at NativeMethodAccessorImpl.java:0 | 6 | 12 | 0 | 31 | 0 | 0 | 4017.0 / 4413.0 | 1.1 | 0.46 |
| 44 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 7 | 11 | 0 | 35 | 0 | 0 | 5703.0 / 9098.0 | 1.6 | 0.95 |
| 45 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 48 | 8 | 0 | 42 | 35 | 0 | 435.0 / 1400.0 | 3.2 | 0.95 |
| 113 | marts | overwrite at NativeMethodAccessorImpl.java:0 | 48 | 6 | 0 | 3 | 3 | 0 | 35.0 / 197.0 | 5.6 | 0.10 |
| 46 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 48 | 5 | 0 | 0 | 42 | 0 | 8.0 / 2065.0 | 258.1 | 0.92 |
| 108 | marts | overwrite at NativeMethodAccessorImpl.java:0 | 13 | 5 | 0 | 3 | 0 | 0 | 1245.0 / 2493.0 | 2.0 | 0.94 |
| 31 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 48 | 5 | 0 | 0 | 232 | 0 | 327.0 / 887.0 | 2.7 | 0.96 |
| 84 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:197 | 13 | 4 | 0 | 0 | 0 | 0 | 889.0 / 2616.0 | 2.9 | 0.93 |
