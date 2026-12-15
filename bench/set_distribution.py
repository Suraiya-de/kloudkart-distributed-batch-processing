# Switch the bench environment's events table between the v1 layout (range distribution + sort, the "before")
# and the current one (hash, no sort).  Usage: KK_ENV=bench spark-submit bench/set_distribution.py range|hash
# Refuses to touch any environment but `bench`.
import sys  # command-line arguments and exit

sys.path.insert(0, "/home/jovyan/work")  # lets the job import the kloudkart package from the work folder

from kloudkart import config as C  # noqa: E402  # settings loader (which environment, which tables)
from kloudkart.spark import build_session  # noqa: E402  # builds the Spark session with the project's settings

mode = sys.argv[1]  # "range" for the old layout, anything else means the current hash layout
s = C.load_settings()  # reads KK_ENV, KK_DATA_ROOT and friends from the environment
if s.env != "bench":  # safety check: this script must never alter prod or dev tables
    sys.exit(f"refusing: KK_ENV is {s.env!r}, not 'bench'")  # stop with an explanatory message
spark = build_session("kk-set-distribution", "default")  # Spark session with the default profile
t = s.table("events")  # fully qualified name of the bench events table
if mode == "range":  # switch to the v1 layout
    spark.sql(f"ALTER TABLE {t} WRITE ORDERED BY event_date, category, event_type")  # sorted, range-distributed writes
else:  # switch to the current layout
    spark.sql(f"ALTER TABLE {t} WRITE UNORDERED")  # drop the sort order
    spark.sql(f"ALTER TABLE {t} SET TBLPROPERTIES ('write.distribution-mode' = 'hash')")  # distribute writes by hash
print(t, {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {t}").collect()  # print the table and its two layout properties
          if r["key"] in ("write.distribution-mode", "sort-order")})  # keep only distribution mode and sort order
