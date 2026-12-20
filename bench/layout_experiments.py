# File-layout experiments: what partitioning, file size, compression and sort order do to query time and bytes scanned.
#   kk layout-experiments (~15 min, needs ~4 GB free); run in batches with ARGS="--only name1,name2,..."
# Same data in every variant (last 6 months of events in throw-away tables in lake.bench) plus the raw exports as a baseline;
# three queries (adwoa_90d, promo_2h, full_scan), median of 3 timed runs. Results: evidence/layout/layout_experiments.json and .md
# A batch that includes `raw_exports` starts a fresh result file; others add to it. Helpers: bench/layout_experiments_parts/.
import sys  # exit code and import path
from pathlib import Path  # locates the project folder from this file

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the project folder, so the packages import from anywhere

from bench.layout_experiments_parts.run import main  # the experiment's entry function

if __name__ == "__main__":  # only when run as a script
    sys.exit(main())  # exit with the experiment's status code
