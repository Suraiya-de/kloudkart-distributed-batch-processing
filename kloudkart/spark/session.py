# Builds a SparkSession from the always-on correctness settings plus a named profile and overrides.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pyspark.sql import SparkSession  # the session class being built

from .correctness import CORRECTNESS  # settings every session gets
from .profiles import PROFILES  # named tuning profiles


def build_session(app_name: str, profile: str = "tuned",  # app name and profile choice
                  overrides: dict[str, str] | None = None) -> SparkSession:  # optional per-run settings
    """Builds or reuses a SparkSession from correctness settings, a profile and overrides; rejects unknown profiles."""
    if profile not in PROFILES:  # reject unknown profile names early
        raise ValueError(f"unknown profile {profile!r}; choose from {sorted(PROFILES)}")  # list the valid ones
    builder = SparkSession.builder.appName(app_name)  # start the builder with the app name
    conf = {**CORRECTNESS, **PROFILES[profile], **(overrides or {})}  # later layers win over earlier ones
    for k, v in conf.items():  # apply each setting in turn
        builder = builder.config(k, v)  # add one setting to the builder
    spark = builder.getOrCreate()  # create the session or reuse the running one
    spark.sparkContext.setLogLevel("WARN")  # keep the console quiet
    return spark  # hand the session back
