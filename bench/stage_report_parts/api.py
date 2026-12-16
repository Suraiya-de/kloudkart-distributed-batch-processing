# Access to the Spark history server's REST API and small number formatters.
from __future__ import annotations  # lets annotations be evaluated lazily

import json  # the API answers in JSON
import os  # reads the optional KK_HISTORY_API override
import urllib.request  # plain HTTP client, no extra dependencies

API = os.environ.get("KK_HISTORY_API", "http://localhost:18080/api/v1")  # the history server started by `kk history-ui`
CORES = 4   # local[4]: the Spark container's pinned CPU limit


def get(path: str):  # fetches one API path and returns the decoded JSON
    """Fetches a path from the Spark history server API and returns the decoded JSON."""
    with urllib.request.urlopen(f"{API}{path}", timeout=60) as r:  # open the URL with a 60 s timeout
        return json.load(r)  # parse the response body


def mb(b) -> str:  # formats a byte count as whole megabytes with thousands separators
    """Formats a byte count as whole megabytes with thousands separators, treating None as zero."""
    return f"{(b or 0) / 1e6:,.0f}"  # None counts as zero
