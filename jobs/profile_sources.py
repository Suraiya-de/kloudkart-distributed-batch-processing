# Entry script: data diagnosis; measures every suspected defect directly on the raw exports (kk profile).
# Independent of the pipeline's cleaning rules; writes nothing to the lake, only evidence/findings/<env>/profile.json.
import json  # writes profile.json
import sys  # module search path and exit code
import time  # timing of the whole job
from pathlib import Path  # locates the project folder from this file

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the project folder, so the packages import from anywhere

from jobs.profile_sources_parts import (  # check groups, part 1
    arrival,
    clock_skew,
    corrections,
    customers,
    discounts,
    duplicates,  # check groups, part 2
    exports,
    inventory,
    load,
    prices_skew,
    promotions,  # check groups, part 3
    vocab_dark,
)
from jobs.profile_sources_parts.results import RESULTS  # every recorded result
from kloudkart import config as C  # settings loader
from kloudkart.spark import build_session  # builds the Spark session


def main() -> int:  # runs every check group in order, then writes profile.json
    """Runs every raw-data check group in order and writes all results to profile.json in the findings folder."""
    s = C.load_settings()  # loads the project settings
    t0 = time.time()  # start time
    spark = build_session("kk-profile-sources")  # starts Spark
    out_dir = s.evidence_dir / "findings" / s.env  # evidence folder for this environment
    out_dir.mkdir(parents=True, exist_ok=True)  # creates it if needed

    ev_files, or_files = inventory.inventory(spark, s)  # file inventory
    products, ev, orders = load.load_sources(spark, s, ev_files, or_files)  # loads products, events and orders
    vocab_dark.vocab_and_dark_days(spark, ev, orders)  # F-01 and dark days
    arrival.arrival_lag(ev)  # F-07 arrival lag
    duplicates.duplicates(ev)  # F-04 duplicates
    prices_skew.prices_and_skew(ev, products)  # F-02 and skew
    exports.order_exports(orders)  # re-exports and pending lines
    clock_skew.clock_skew(ev, orders)  # F-03 gateway clock skew
    dd = customers.customers(orders, products)  # customers, gifts, resellers
    promos = promotions.promotions(spark, s)  # promotion calendar
    discounts.discounts(promos, dd, products)  # mis-recorded discounts
    corrections.corrections(spark, s, dd)  # Finance corrections

    RESULTS["_meta"] = {"data_root": str(s.data_root), "seconds": round(time.time() - t0, 1),  # where the data came from, how long it took
                        "spark_app_id": spark.sparkContext.applicationId}  # and the Spark application id
    (out_dir / "profile.json").write_text(json.dumps(RESULTS, indent=2, default=str))  # writes the results
    print(f"\nwrote {out_dir / 'profile.json'} in {time.time() - t0:.0f}s")  # tells the operator
    return 0  # success


if __name__ == "__main__":  # only when executed as a script, not when imported
    sys.exit(main())  # passes main()'s result to the process exit code
