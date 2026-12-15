# Constants of the layout experiments: sample size, repeats, namespace, output folder and the table layout variants.
SAMPLE_MONTHS = 6  # how many of the latest months of events are copied into each variant
REPEATS = 3  # timed runs per query (after one warm-up)
NS = "lake.bench"  # throw-away namespace that holds the variant tables
OUT = "/home/jovyan/work/evidence/layout"  # where the JSON and markdown results are written

# name -> (partition clause, ordered-by clause or None, codec, target file MB, description)
VARIANTS = {  # every layout that is compared
    "months_zstd_sorted_128mb": ("PARTITIONED BY (months(event_ts))",  # partitioned by month
                                 "event_date, category, event_type", "zstd", 128,  # sorted, zstd, 128 MB files
                                 "production v1 layout"),  # what production used first
    "days_zstd_sorted_128mb": ("PARTITIONED BY (days(event_ts))",  # partitioned by day
                               "event_date, category, event_type", "zstd", 128,  # sorted, zstd, 128 MB files
                               "daily partitions (migration M001, recent data)"),  # the layout after migration M001
    "unpartitioned_zstd_sorted_128mb": ("", "event_date, category, event_type", "zstd", 128,  # no partitions, sorted
                                        "no partitioning, sorted"),  # isolates the partitioning effect
    "months_zstd_unsorted_128mb": ("PARTITIONED BY (months(event_ts))", None, "zstd", 128,  # monthly, not sorted
                                   "no sort order within files"),  # isolates the sorting effect
    "months_snappy_sorted_128mb": ("PARTITIONED BY (months(event_ts))",  # monthly partitions
                                   "event_date, category, event_type", "snappy", 128,  # sorted, snappy codec
                                   "snappy instead of zstd"),  # isolates the codec
    "months_gzip_sorted_128mb": ("PARTITIONED BY (months(event_ts))",  # monthly partitions
                                 "event_date, category, event_type", "gzip", 128,  # sorted, gzip codec
                                 "gzip instead of zstd"),  # isolates the codec
    "days_zstd_unsorted_8mb": ("PARTITIONED BY (days(event_ts))", None, "zstd", 8,  # daily, unsorted, 8 MB target files
                               "many small files (what un-compacted daily writes leave)"),  # the small-files case
}  # end of the variants
