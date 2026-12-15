#!/usr/bin/env python3
# The single-machine alternative: the same curated build and promotion report in DuckDB, one process, no cluster.
# Same inputs, rules and outputs as the Spark pipeline (curated events and order lines as zstd Parquet, promotions as CSV).
#   inside the 2 GB / 2 CPU laptop container:  python bench/duckdb_pipeline.py --data /home/jovyan/data/history \
#       --out /home/jovyan/work/scratch/duckdb --memory-limit 1500MB --threads 2
# Run under bench/mem_probe.py for peak memory (bench/single_machine.sh). Helpers: bench/duckdb_pipeline_parts/.
from __future__ import annotations  # keeps annotation handling the same as before the split

import sys  # exit code and import path

sys.path.insert(0, "/home/jovyan/work")  # the work folder holds the kloudkart and bench packages

from bench.duckdb_pipeline_parts.common import T0, TIMINGS, lst, step  # noqa: E402,F401  # kept so the old names still import
from bench.duckdb_pipeline_parts.run import main  # noqa: E402  # the pipeline's entry function

if __name__ == "__main__":  # only when run as a script
    sys.exit(main())  # exit with the pipeline's status code
