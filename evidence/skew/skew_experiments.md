Sample: 31,599,681 curated events since 2026-04-01; product 10846 carries 13.8% of them. App `local-1797301254764`.

| variant | s | join/slowest stage | tasks | task p50 ms | task max ms | max/p50 | shuffle read p50 MB | shuffle read max MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| smj_no_aqe | 56.0 | 15 | 64 | 1063 | 21690 | 20.4 | 8.1 | 119.3 | 138.6 |
| smj_aqe_skew | 56.4 | 30 | 38 | 2691 | 6546 | 2.4 | 21.8 | 46.8 | 0.0 |
| broadcast | 28.6 | 40 | 19 | 6595 | 7562 | 1.1 | 0.0 | 0.0 | 0.0 |
| agg_product | 1.6 | 49 | 19 | 249 | 449 | 1.8 | 0.0 | 0.0 | 0.0 |
