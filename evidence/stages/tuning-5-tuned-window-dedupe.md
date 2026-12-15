### kk-rebuild `local-1797257824907` (tuning-5-tuned-window-dedupe): 0 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 48 | 284 | 54 | 1 | 23 | 23 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 97 | 14 | 4 | 6 | 6 | 0 | 0 |
| finance_corrections | 21 | 42 | 7 | 1 | 5 | 5 | 0 | 0 |
| order_lines | 10 | 31 | 19 | 69 | 36 | 36 | 0 | 0 |
| events | 10 | 178 | 197 | 47 | 993 | 993 | 5,570 | 706 |
| reference | 4 | 4 | 2 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 4 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 47 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 5 | 74 | 0 | 429 | 564 | 706 | 61179.0 / 61606.0 | 1.0 | 0.87 |
| 45 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 51 | 23 | 564 | 0 | 0 | 963.0 / 27779.0 | 28.8 | 0.99 |
| 40 | events | collect at /home/jovyan/work/kloudkart/pipeline.py:121 | 78 | 39 | 23 | 0 | 0 | 0 | 1100.0 / 16061.0 | 14.6 | 0.98 |
| 50 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 33 | 0 | 0 | 429 | 0 | 28715.0 / 29279.0 | 1.0 | 0.90 |
| 56 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 8 | 7 | 0 | 0 | 0 | 0 | 3645.0 / 4625.0 | 1.3 | 0.97 |
| 144 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 6 | 0 | 14 | 0 | 0 | 3733.0 / 4004.0 | 1.1 | 0.79 |
| 140 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 13 | 5 | 0 | 1 | 0 | 0 | 1035.0 / 3285.0 | 3.2 | 0.90 |
| 143 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 5 | 0 | 0 | 0 | 0 | 173.0 / 181.0 | 1.0 | 0.03 |
| 142 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 5 | 0 | 0 | 0 | 0 | 1.0 / 24.0 | 24.0 | 0.01 |
| 62 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 1 | 5 | 0 | 0 | 17 | 0 | 4662.0 / 4662.0 | 1.0 | 0.25 |
| 104 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:197 | 13 | 5 | 0 | 0 | 0 | 0 | 1221.0 / 2307.0 | 1.9 | 0.93 |
| 59 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 4 | 0 | 17 | 19 | 0 | 4321.0 / 4321.0 | 1.0 | 0.25 |
