# Uneven work across tasks: what the hot product (13.5 % of events, D-8) does to a shuffle, and what fixes it.
#   make skew-experiments      (~5 min, reads lake.curated.events, writes nothing but evidence/skew/*)
# Variants: sort-merge join without/with adaptive skew splitting, broadcast join, and a plain per-product aggregation.
# Reports wall time and, for the join's reduce stage, median/max task time and shuffle bytes. Helpers: bench/skew_experiments_parts/.
import sys  # exit code and import path

sys.path.insert(0, "/home/jovyan/work")  # lets the job import kloudkart and bench from the work folder

from bench.skew_experiments_parts.run import main  # noqa: E402  # the experiment's entry function

if __name__ == "__main__":  # only when run as a script
    sys.exit(main())  # exit with the experiment's status code
