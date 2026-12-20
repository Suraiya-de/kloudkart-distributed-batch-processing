# Triple the volume without storing it: the events phase at N x the history. Usage via the launcher:
#   kk scale-test --replicas 3 --scope 2025-11   (one month at 3x; --scan-only stops after the key scan)
# Raw rows are replicated in flight (ids suffixed with #<copy>); only the output goes to throw-away lake.bench.events_scale.
# Results: evidence/scale/scale_test.jsonl. Helpers live in bench/scale_test_parts/ (config, data, watchdog, run).
import sys  # exit code and import path
from pathlib import Path  # locates the project folder from this file

DESCRIPTION = "Triple the volume without storing it: the events phase at N x the history."  # one-line description used for --help

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the project folder, so kloudkart and bench import

from bench.scale_test_parts.run import main  # the test's entry function

if __name__ == "__main__":  # only when run as a script
    sys.exit(main(DESCRIPTION))  # exit with the test's status code
