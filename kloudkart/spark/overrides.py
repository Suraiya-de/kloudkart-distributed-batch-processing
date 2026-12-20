# Parses the --conf key=value pairs given on the command line into a settings dictionary.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)


def parse_overrides(pairs: list[str] | None) -> dict[str, str]:  # --conf key=value pairs from the command line
    """Turns key=value strings from --conf into a dictionary, raising ValueError on a malformed pair."""
    out = {}  # collected settings
    for p in pairs or []:  # no pairs means nothing to parse
        k, _, v = p.partition("=")  # split at the first equals sign
        if not k or not _:  # a missing key or missing equals sign is a typo
            raise ValueError(f"--conf expects key=value, got {p!r}")  # say what was wrong
        out[k.strip()] = v.strip()  # store the trimmed pair
    return out  # the parsed settings
