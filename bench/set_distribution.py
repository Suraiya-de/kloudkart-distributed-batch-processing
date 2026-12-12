"""Switch the bench environment's events table between the v1 layout (range
distribution + sort, the "before") and the current one (hash, no sort).

    KK_ENV=bench spark-submit bench/set_distribution.py range|hash

Refuses to touch any environment but `bench`.
"""
import sys

sys.path.insert(0, "/home/jovyan/work")

from kloudkart import config as C  # noqa: E402
from kloudkart.spark import build_session  # noqa: E402

mode = sys.argv[1]
s = C.load_settings()
if s.env != "bench":
    sys.exit(f"refusing: KK_ENV is {s.env!r}, not 'bench'")
spark = build_session("kk-set-distribution", "default")
t = s.table("events")
if mode == "range":
    spark.sql(f"ALTER TABLE {t} WRITE ORDERED BY event_date, category, event_type")
else:
    spark.sql(f"ALTER TABLE {t} WRITE UNORDERED")
    spark.sql(f"ALTER TABLE {t} SET TBLPROPERTIES ('write.distribution-mode' = 'hash')")
print(t, {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {t}").collect()
          if r["key"] in ("write.distribution-mode", "sort-order")})
