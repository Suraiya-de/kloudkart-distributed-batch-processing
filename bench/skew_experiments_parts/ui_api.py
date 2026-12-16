# Queries to the live Spark UI REST API: the stages that belong to one job group.
import json  # the API answers in JSON
import urllib.request  # plain HTTP client


def rest(path: str):  # fetches one UI API path and returns the decoded JSON
    """Fetches a path from the live Spark UI REST API on localhost:4040 and returns the decoded JSON."""
    with urllib.request.urlopen(f"http://localhost:4040/api/v1{path}", timeout=30) as r:  # open with a 30 s timeout
        return json.load(r)  # parse the response body


def group_stages(app_id: str, group: str) -> list[dict]:  # completed stages of the jobs in one job group
    """Returns the completed stages that belong to the jobs of one job group, using the Spark UI API."""
    jobs = [j for j in rest(f"/applications/{app_id}/jobs") if j.get("jobGroup") == group]  # jobs of the group
    ids = {s for j in jobs for s in j["stageIds"]}  # all their stage ids
    return [s for s in rest(f"/applications/{app_id}/stages?status=complete")  # completed stages of the application
            if s["stageId"] in ids]  # only those of the group
