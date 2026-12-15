### kk-rebuild `local-1797251238426` (tuned-full-v3): 1,093 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 49 | 339 | 171 | 2 | 119 | 119 | 811 | 12 |
| reconcile_and_quality_gate | 23 | 303 | 56 | 11 | 59 | 59 | 0 | 0 |
| finance_corrections | 26 | 494 | 34 | 2 | 180 | 180 | 0 | 0 |
| order_lines | 10 | 49 | 94 | 682 | 381 | 381 | 1,544 | 87 |
| events | 13 | 267 | 795 | 238 | 6,162 | 6,162 | 28,244 | 2,699 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 1 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 2 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 89 | 264 | 24 | 1,624 | 0 | 1,074 | 2024.0 / 74894.0 | 37.0 | 1.00 |
| 52 | events | overwrite at NativeMethodAccessorImpl.java:0 | 25 | 234 | 0 | 0 | 4,538 | 0 | 38675.0 / 63291.0 | 1.6 | 0.97 |
| 50 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 89 | 208 | 24 | 4,538 | 0 | 0 | 1706.0 / 50370.0 | 29.5 | 1.00 |
| 42 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 13 | 86 | 0 | 0 | 1,624 | 1,625 | 28282.0 / 28961.0 | 1.0 | 0.96 |
| 58 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 10 | 43 | 0 | 0 | 0 | 0 | 19631.0 / 23571.0 | 1.2 | 0.98 |
| 174 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 8 | 28 | 0 | 90 | 0 | 0 | 14258.0 / 15017.0 | 1.1 | 0.98 |
| 176 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 27 | 0 | 0 | 3 | 0 | 785.0 / 785.0 | 1.0 | 0.01 |
| 170 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 58 | 24 | 1 | 3 | 0 | 0 | 1533.0 / 2651.0 | 1.7 | 0.97 |
| 173 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 24 | 0 | 0 | 0 | 0 | 140.0 / 157.0 | 1.1 | 0.01 |
| 172 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 24 | 0 | 0 | 0 | 0 | 1.0 / 35.0 | 35.0 | 0.00 |
| 61 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 21 | 0 | 194 | 186 | 87 | 20995.0 / 21391.0 | 1.0 | 0.98 |
| 134 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:197 | 58 | 21 | 1 | 0 | 0 | 0 | 1298.0 / 2558.0 | 2.0 | 0.98 |
