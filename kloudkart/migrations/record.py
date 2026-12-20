# The Migration record: an id, a description and the function that applies it.
# Each migration runs once, in order, and is recorded in audit.schema_migrations; re-running is a no-op.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from collections.abc import Callable  # type of the apply function
from dataclasses import dataclass  # builds the immutable Migration record

from pyspark.sql import SparkSession  # Spark session type

from ..config import Settings  # settings type


@dataclass(frozen=True)  # immutable so the registry cannot be altered by accident
class Migration:  # one schema or layout change
    id: str  # e.g. "M001"
    description: str  # what the migration does, in a line
    apply: Callable[[SparkSession, Settings, str], dict]  # does the work and returns details for the log
