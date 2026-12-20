# Reads the arrival partition (day or legacy month) from a raw file's folder name.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

import re  # folder-name patterns

from .records import SchemaContractViolation  # raised when the folder layout is unknown

# Arrival partition encoded in the folder name, per contract version.
_ARRIVAL = {  # source -> pattern that captures the arrival day or month
    "clickstream": re.compile(r"/(?:ingest_date=(?P<day>\d{4}-\d{2}-\d{2})"  # platform: ingest_date=YYYY-MM-DD
                              r"|year=(?P<y>\d{4})/month=(?P<m>\d{2}))/"),  # legacy: year=YYYY/month=MM
    "orders": re.compile(r"/export_date=(?P<day>\d{4}-\d{2}-\d{2})/"),  # orders: export_date=YYYY-MM-DD
}  # end of the patterns


def _partition_of(source: str, path: str) -> str:  # arrival partition of one file
    """Returns a file arrival day (or legacy YYYY-MM month) from its folder name, or raises if the layout is unknown."""
    m = _ARRIVAL[source].search(path)  # look for the arrival folder in the path
    if not m:  # the file is outside any recognised folder
        raise SchemaContractViolation(  # stop with an explanation
            f"{path}: file is not inside a recognised arrival folder "  # name the file
            f"({_ARRIVAL[source].pattern}). Raw exports must keep the "  # show the expected pattern
            "generator's folder layout.")  # say what to fix
    return m.group("day") or f"{m.group('y')}-{m.group('m')}"  # the day, or YYYY-MM for legacy folders
