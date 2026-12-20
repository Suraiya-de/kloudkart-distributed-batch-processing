# Helpers that turn a raw file path into the lineage value stored on rows, plus a dict-to-Spark-map helper.
from pyspark.sql import (  # Column is the type hint; F is Spark's built-in function library
    Column,
)
from pyspark.sql import functions as F


def _map(d: dict[str, str]) -> Column:  # builds a literal Spark map column from a Python dict (used for event-name lookup)
    """Turns a Python dict into a literal Spark map column for lookups."""
    return F.create_map(*[F.lit(x) for kv in d.items() for x in kv])  # flattens key/value pairs into create_map's arguments


# Raw file relative to the export root, e.g. 'clickstream/ingest_date=2025-11-03/part-00000.parquet'. Half the bytes of the absolute
# URI on each of ~100 M rows travelling through the write shuffle, and the same value whichever folder the history is mounted on.
def relative_source(path: Column) -> Column:  # Spark-side relative path of the raw file
    """Returns a Spark column with the raw file path cut down to its last two or three segments."""
    return F.regexp_extract(path, r"((?:clickstream|orders)/[^/]+(?:/month=\d{2})?/[^/]+)$", 1)  # keeps the last 2-3 path segments


def relative_path(path: str) -> str:  # Python twin of relative_source, for the driver-side file list
    """Returns the relative part of a raw file path in plain Python, or the path unchanged if no match."""
    import re  # regular expressions, imported lazily
    m = re.search(r"((?:clickstream|orders)/[^/]+(?:/month=\d{2})?/[^/]+)$", path)  # same pattern as the Spark version
    return m.group(1) if m else path  # the relative part, or the path unchanged when it does not match
