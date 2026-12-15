# Spark settings applied to every session whatever the profile, so tuning can never change an answer.
# Correctness settings (time zone, ANSI mode, no schema merging) are identical in every run.

# Applied to every session, whatever the profile.
CORRECTNESS = {  # setting name -> value, merged under every profile
    # Ghana keeps GMT all year (UTC+0, no daylight saving), so "local" and UTC
    # coincide. Pinning the session to UTC makes that explicit and stops the
    # container's or a laptop's zone from shifting naive timestamps.
    "spark.sql.session.timeZone": "UTC",  # session time zone fixed to UTC
    # Fail on overflow or bad casts instead of returning NULL.
    "spark.sql.ansi.enabled": "true",  # ANSI mode: errors instead of silent NULLs
    # Never merge or infer schemas from raw files.
    "spark.sql.parquet.mergeSchema": "false",  # no Parquet schema merging
    "spark.sql.sources.partitionColumnTypeInference.enabled": "false",  # no partition type inference
    # Parquet timestamps are read exactly as their logical type says.
    "spark.sql.parquet.inferTimestampNTZ.enabled": "true",  # honour timestamp logical types
    # The container is the cluster: 4 CPUs (cgroup quota), local mode.
    "spark.master": "local[4]",  # local mode with four cores
    "spark.ui.showConsoleProgress": "false",  # keep progress bars out of the logs
}  # end of the correctness settings
