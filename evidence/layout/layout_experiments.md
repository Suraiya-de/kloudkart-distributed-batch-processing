| variant | files | size MB | avg file MB | write s | adwoa_90d: s / MB in files read / files / M rows scanned | promo_2h: s / MB in files read / files / M rows scanned | full_scan: s / MB in files read / files / M rows scanned |
|---|---|---|---|---|---|---|---|
| raw_exports | 186 | 538 | 2.89 | - | 3.52 / 538 / 186 / 16.1 | 0.63 / 538 / 186 / 1.0 | 3.12 / 538 / 186 / 31.6 |
| months_zstd_sorted_128mb | 12 | 499 | 41.6 | 176.6 | 1.72 / 258 / 7 / 16.4 | 0.36 / 79 / 1 / 4.9 | 1.16 / 499 / 12 / 31.6 |
| days_zstd_sorted_128mb | 189 | 476 | 2.5 | 188.4 | 1.79 / 242 / 94 / 16.0 | 0.22 / 4 / 1 / 0.3 | 1.38 / 476 / 189 / 31.6 |
| unpartitioned_zstd_sorted_128mb | 6 | 504 | 84.0 | 150.0 | 1.66 / 315 / 4 / 19.7 | 0.33 / 94 / 1 / 5.9 | 0.9 / 504 / 6 / 31.6 |
| months_zstd_unsorted_128mb | 7 | 531 | 75.9 | 104.1 | 2.42 / 275 / 4 / 16.4 | 0.51 / 83 / 1 / 4.9 | 1.23 / 531 / 7 / 31.6 |
| months_snappy_sorted_128mb | 13 | 695 | 53.5 | 163.4 | 1.96 / 361 / 7 / 16.4 | 0.31 / 99 / 1 / 4.4 | 1.1 / 695 / 13 / 31.6 |
| months_gzip_sorted_128mb | 12 | 493 | 41.1 | 186.6 | 2.02 / 255 / 7 / 16.4 | 0.37 / 78 / 1 / 4.9 | 1.03 / 493 / 12 / 31.6 |
| days_zstd_unsorted_8mb | 186 | 491 | 2.6 | 112.5 | 2.66 / 249 / 93 / 16.0 | 0.21 / 4 / 1 / 0.3 | 1.81 / 491 / 186 / 31.6 |
