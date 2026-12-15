# Named tuning profiles: the before/after steps reported in runtime_report.md; every job accepts --profile.
# spark-defaults.conf (mounted read-only) supplies Iceberg, the "lake" catalog, 4 GB driver memory, event logging.
from .tuned import TUNED  # the production profile

PROFILES: dict[str, dict[str, str]] = {  # profile name -> settings layered over CORRECTNESS
    # Spark 4.1 out of the box (AQE is on by default since 3.2).
    "default": {},  # no overrides at all
    # Step 0 for the report: what Spark 2.x-era advice assumed.
    "no_aqe": {  # adaptive execution switched off
        "spark.sql.adaptive.enabled": "false",  # AQE off
    },  # end of no_aqe
    # Step 1: right-size shuffle partitions for 4 cores and ~100 M rows, but
    # without AQE, to isolate its effect.
    "partitions_only": {  # partition count tuned, AQE still off
        "spark.sql.adaptive.enabled": "false",  # AQE off
        "spark.sql.shuffle.partitions": "48",  # right-sized shuffle partitions
    },  # end of partitions_only
    # The production profile.
    "tuned": TUNED,  # everything measured in the runtime report
}  # end of the profiles table
