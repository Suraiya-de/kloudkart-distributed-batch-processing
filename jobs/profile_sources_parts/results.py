# Shared result store of the profile job: the RESULTS dict, a row collector and record() which stores and prints a result.
from pyspark.sql import DataFrame  # type of the frames collected

RESULTS: dict[str, object] = {}  # every recorded result by key; written to profile.json at the end


def rows(df: DataFrame, limit: int = 200) -> list[dict]:  # collects up to `limit` rows of a frame as plain dicts
    """Returns up to limit rows of a DataFrame as a list of plain dicts."""
    return [r.asDict(recursive=True) for r in df.limit(limit).collect()]  # nested rows become nested dicts


def record(key: str, value, show: bool = True):  # stores a result under `key` and (optionally) prints it
    """Stores a result under key in RESULTS and, unless show is False, prints a readable preview of it."""
    RESULTS[key] = value  # keeps it for profile.json
    if show:  # printing can be switched off
        print(f"\n### {key}")  # heading for this result
        if isinstance(value, list):  # a list of rows
            for r in value[:40]:  # at most 40 of them
                print("  ", r)  # one row per line
            if len(value) > 40:  # some were cut
                print(f"   ... {len(value) - 40} more")  # says how many
        else:  # a single value
            print("  ", value)  # prints it as it is
