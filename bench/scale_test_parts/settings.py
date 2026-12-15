# Constants of the scale test: result file, throw-away table and the free-disk floor.
OUT = "/home/jovyan/work/evidence/scale/scale_test.jsonl"  # one JSON row per run is appended here
TABLE = "lake.bench.events_scale"  # throw-away Iceberg table, dropped with its files at the end
MIN_FREE_GB = 8      # refuse to start below this; the run's watchdog stops at 5 GB
