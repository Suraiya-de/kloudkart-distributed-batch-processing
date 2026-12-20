# Entry script: the summary tables quoted in data_findings.md, memo.md and improvement.md (kk facts).
# Read-only and lock-free. Output: evidence/findings/<env>/facts_for_docs.txt
import sys  # module search path and exit code
from pathlib import Path  # locates the project folder from this file

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the project folder, so the packages import from anywhere

from jobs.facts_for_docs_parts.daily_blocks import (
    add_daily_blocks,  # daily-activity tables
)
from jobs.facts_for_docs_parts.order_blocks import add_order_blocks  # order-line tables
from jobs.facts_for_docs_parts.promo_blocks import add_promo_blocks  # promotion tables
from jobs.facts_for_docs_parts.writer import write_facts  # saves the text file
from kloudkart import config as C  # settings loader
from kloudkart.spark import build_session  # builds the Spark session


def main() -> int:  # computes every table, writes and prints them
    """Builds the summary tables quoted in the docs from three marts, saves them to a text file and prints them."""
    s = C.load_settings()  # loads the project settings
    spark = build_session("kk-facts", "default")  # starts Spark with the default profile
    out: list[str] = []  # the formatted tables, in order
    add_order_blocks(out, spark.table(s.table("order_lines")))  # tables from the order lines
    add_daily_blocks(out, spark.table(s.table("daily_category_activity")))  # tables from the daily mart
    add_promo_blocks(out, spark.table(s.table("promo_performance")))  # tables from the promotion mart
    path = write_facts(s, out)  # saves them to the evidence folder
    print("\n\n".join(out))  # shows them to the operator
    print(f"\nwrote {path}")  # says where the file went
    spark.stop()  # releases the Spark session
    return 0  # success


if __name__ == "__main__":  # only when executed as a script, not when imported
    sys.exit(main())  # passes main()'s result to the process exit code
