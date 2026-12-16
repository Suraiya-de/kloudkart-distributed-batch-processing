# Reads the live Spark UI REST API.
import json  # the API answers in JSON
import urllib.request  # plain HTTP client


def rest(path: str):  # fetches one UI API path and returns the decoded JSON
    """Fetches one path from the local Spark UI REST API on port 4040 and returns the decoded JSON."""
    with urllib.request.urlopen(f"http://localhost:4040/api/v1{path}", timeout=30) as r:  # open with a 30 s timeout
        return json.load(r)  # parse the response body
