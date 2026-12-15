### kk-rebuild `local-1797257258843` (tuning-4-tuned): 233 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 48 | 284 | 54 | 1 | 23 | 23 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 97 | 12 | 4 | 6 | 6 | 0 | 0 |
| finance_corrections | 21 | 42 | 6 | 1 | 5 | 5 | 0 | 0 |
| order_lines | 10 | 32 | 18 | 69 | 36 | 36 | 0 | 0 |
| events | 13 | 189 | 127 | 66 | 576 | 576 | 0 | 0 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 3 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 50 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 46 | 23 | 412 | 0 | 0 | 629.0 / 31087.0 | 49.4 | 0.99 |
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 44 | 23 | 164 | 0 | 0 | 855.0 / 23936.0 | 28.0 | 0.98 |
| 52 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 32 | 0 | 0 | 412 | 0 | 26840.0 / 27063.0 | 1.0 | 0.89 |
| 58 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 8 | 8 | 0 | 0 | 0 | 0 | 3940.0 / 5134.0 | 1.3 | 0.96 |
| 142 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 13 | 5 | 0 | 1 | 0 | 0 | 1002.0 / 3415.0 | 3.4 | 0.89 |
| 146 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 5 | 0 | 14 | 0 | 0 | 3302.0 / 3527.0 | 1.1 | 0.82 |
| 145 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 5 | 0 | 0 | 0 | 0 | 193.0 / 198.0 | 1.0 | 0.04 |
| 144 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 5 | 0 | 0 | 0 | 0 | 1.0 / 45.0 | 45.0 | 0.01 |
| 42 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 4 | 5 | 0 | 0 | 164 | 0 | 4221.0 / 4652.0 | 1.1 | 0.89 |
| 61 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 4 | 0 | 17 | 19 | 0 | 4319.0 / 4319.0 | 1.0 | 0.25 |
| 106 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:197 | 13 | 4 | 0 | 0 | 0 | 0 | 910.0 / 2158.0 | 2.4 | 0.91 |
| 148 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 4 | 0 | 0 | 1 | 0 | 423.0 / 423.0 | 1.0 | 0.03 |
