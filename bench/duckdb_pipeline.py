#!/usr/bin/env python3
# The single-machine alternative: the same curated build and promotion report in DuckDB, one process, no cluster.
# Same inputs, rules and outputs as the Spark pipeline (curated events and order lines as zstd Parquet, promotions as CSV).
#   inside the 2 GB / 2 CPU laptop container:  python bench/duckdb_pipeline.py --data /home/jovyan/data/history \
#       --out /home/jovyan/work/scratch/duckdb --memory-limit 1500MB --threads 2
# Run under bench/mem_probe.py for peak memory (kk single-machine). Helpers: bench/duckdb_pipeline_parts/.
from __future__ import annotations  # lets annotations be evaluated lazily

import sys  # exit code and import path
from pathlib import Path  # locates the project folder from this file

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the project folder, so the packages import from anywhere

from bench.duckdb_pipeline_parts.common import T0, TIMINGS, lst, step  # noqa: F401  # kept so the old names still import
from bench.duckdb_pipeline_parts.run import main  # the pipeline's entry function

if __name__ == "__main__":  # only when run as a script
    sys.exit(main())  # exit with the pipeline's status code
