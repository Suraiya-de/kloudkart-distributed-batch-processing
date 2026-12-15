# Triple the volume without storing it: the events phase at N x the history. Usage via make:
#   make scale-test ARGS="--replicas 3 --scope 2025-11"   (one month at 3x; --scan-only stops after the key scan)
# Raw rows are replicated in flight (ids suffixed with #<copy>); only the output goes to throw-away lake.bench.events_scale.
# Results: evidence/scale/scale_test.jsonl. Helpers live in bench/scale_test_parts/.
import sys  # exit code and import path

DESCRIPTION = "Triple the volume without storing it: the events phase at N x the history."  # one-line description used for --help

sys.path.insert(0, "/home/jovyan/work")  # lets the job import kloudkart and bench from the work folder

from bench.scale_test_parts.run import main  # noqa: E402  # the test's entry function

if __name__ == "__main__":  # only when run as a script
    sys.exit(main(DESCRIPTION))  # exit with the test's status code
