# Uneven work across tasks: what the hot product (13.5 % of events, D-8) does to a shuffle, and what fixes it.
#   kk skew-experiments      (~5 min, reads lake.curated.events, writes nothing but evidence/skew/*)
# Variants: sort-merge join without/with adaptive skew splitting, broadcast join, and a plain per-product aggregation.
# Reports wall time and, for the join's reduce stage, median/max task time and shuffle bytes. Helpers: bench/skew_experiments_parts/.
import sys  # exit code and import path
from pathlib import Path  # locates the project folder from this file

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the project folder, so the packages import from anywhere

from bench.skew_experiments_parts.run import main  # the experiment's entry function

if __name__ == "__main__":  # only when run as a script
    sys.exit(main())  # exit with the experiment's status code
