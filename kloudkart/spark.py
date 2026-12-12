"""SparkSession construction with named, measurable tuning profiles.

spark-defaults.conf (mounted read-only) supplies the plumbing: the Iceberg
runtime, the "lake" catalog, 4 GB of driver memory and event logging. It
deliberately leaves every performance setting at Spark's default. The
profiles below are the before/after steps reported in runtime_report.md; every
job accepts --profile so any step can be re-measured.

Correctness settings (time zone, ANSI mode, no schema merging) are NOT part of
the profiles: they are identical in every run, so a tuning step can never
change an answer, only how long it takes.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

# Applied to every session, whatever the profile.
CORRECTNESS = {
    # Ghana keeps GMT all year (UTC+0, no daylight saving), so "local" and UTC
    # coincide. Pinning the session to UTC makes that explicit and stops the
    # container's or a laptop's zone from shifting naive timestamps.
    "spark.sql.session.timeZone": "UTC",
    # Fail on overflow or bad casts instead of returning NULL.
    "spark.sql.ansi.enabled": "true",
    # Never merge or infer schemas from raw files.
    "spark.sql.parquet.mergeSchema": "false",
    "spark.sql.sources.partitionColumnTypeInference.enabled": "false",
    # Parquet timestamps are read exactly as their logical type says.
    "spark.sql.parquet.inferTimestampNTZ.enabled": "true",
    # The container is the cluster: 4 CPUs (cgroup quota), local mode.
    "spark.master": "local[4]",
    "spark.ui.showConsoleProgress": "false",
}

PROFILES: dict[str, dict[str, str]] = {
    # Spark 4.1 out of the box (AQE is on by default since 3.2).
    "default": {},
    # Step 0 for the report: what Spark 2.x-era advice assumed.
    "no_aqe": {
        "spark.sql.adaptive.enabled": "false",
    },
    # Step 1: right-size shuffle partitions for 4 cores and ~100 M rows, but
    # without AQE, to isolate its effect.
    "partitions_only": {
        "spark.sql.adaptive.enabled": "false",
        "spark.sql.shuffle.partitions": "48",
    },
    # The production profile. Each setting measured in runtime_report.md §3;
    # skew handling in decisions/ADR-004.
    "tuned": {
        "spark.sql.adaptive.enabled": "true",
        # No Python UDFs and no caching of large data: give execution (sorts,
        # aggregates) more of the 4 GB heap than the 0.6 default (runtime_report.md §3).
        "spark.memory.fraction": "0.75",
        # Shuffle and spill files: zstd instead of lz4 roughly halves the
        # ~10 GB of temporary disk a full rebuild writes (laptop disk, runtime_report.md §3).
        "spark.io.compression.codec": "zstd",
        # Start wide enough that no shuffle partition spills, let AQE merge.
        "spark.sql.shuffle.partitions": "64",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.advisoryPartitionSizeInBytes": "128m",
        "spark.sql.adaptive.coalescePartitions.minPartitionSize": "16m",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        # The catalogue (1,200 rows) and promotion calendar are always broadcast.
        "spark.sql.autoBroadcastJoinThreshold": "32m",
        # The jobs pass an explicit list of ~9,200 validated files. Above this
        # threshold Spark lists them with a distributed job, one task per file
        # (measured: minutes); below it the driver stats them directly.
        "spark.sql.sources.parallelPartitionDiscovery.threshold": "100000",
        # Many tiny micro-batch files: pack several into one read task.
        "spark.sql.files.maxPartitionBytes": "128m",
        "spark.sql.files.openCostInBytes": "1m",
        # Iceberg: vectorised Parquet reads, and the planner may split files.
        "spark.sql.iceberg.vectorization.enabled": "true",
        "spark.sql.parquet.columnarReaderBatchSize": "4096",
    },
}


def build_session(app_name: str, profile: str = "tuned",
                  overrides: dict[str, str] | None = None) -> SparkSession:
    if profile not in PROFILES:
        raise ValueError(f"unknown profile {profile!r}; choose from {sorted(PROFILES)}")
    builder = SparkSession.builder.appName(app_name)
    conf = {**CORRECTNESS, **PROFILES[profile], **(overrides or {})}
    for k, v in conf.items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def parse_overrides(pairs: list[str] | None) -> dict[str, str]:
    """--conf key=value pairs from the command line."""
    out = {}
    for p in pairs or []:
        k, _, v = p.partition("=")
        if not k or not _:
            raise ValueError(f"--conf expects key=value, got {p!r}")
        out[k.strip()] = v.strip()
    return out
