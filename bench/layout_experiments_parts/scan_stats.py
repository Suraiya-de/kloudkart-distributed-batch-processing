# Bytes and files a query actually read, taken from the Spark UI's SQL scan metrics.
from .ui_api import rest  # live UI API reader


def _metric_value(v: str) -> int:  # '1,234', '12.3 MiB' or 'total (min, med, max)\n12.3 MiB (...)' -> int
    """Converts Spark UI metric text like '1,234' or '12.3 MiB' to a whole number of bytes or count, else 0."""
    first = str(v).strip().splitlines()[-1] if "total" in str(v) else str(v).strip()  # the line that holds the total
    num, *unit = first.replace(",", "").split()[:2]  # number and optional unit
    mult = {"B": 1, "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3}.get(unit[0] if unit else "B", 1)  # bytes per unit
    try:  # the number may not parse
        return int(float(num) * mult)  # value in bytes (or a plain count)
    except ValueError:  # not a number
        return 0  # count it as zero


def scan_stats(app_id: str, group: str) -> dict:  # bytes and files read by every job in a job group (from the live UI API)
    """Reads the Spark UI API; returns files read and skipped, bytes, rows and tasks for one job group's scans."""
    jobs = [j for j in rest(f"/applications/{app_id}/jobs") if j.get("jobGroup") == group]  # the group's jobs
    stage_ids = {s for j in jobs for s in j["stageIds"]}  # their stage ids
    stages = [s for s in rest(f"/applications/{app_id}/stages") if s["stageId"] in stage_ids]  # their stages
    sql = [q for q in rest(f"/applications/{app_id}/sql?details=true&length=1000000")  # all SQL executions
           if set(q.get("successJobIds", [])) & {j["jobId"] for j in jobs}]  # those that ran the group's jobs
    # Iceberg scans report their own metrics (Spark's task input metrics stay
    # ~0 for them); plain Parquet scans report Spark's file-source metrics.
    wanted = {"number of result data files": "files_read",  # Iceberg: files in the scan
              "number of skipped data files": "files_skipped",  # Iceberg: files pruned
              "total data file size (bytes)": "bytes_in_files_read",  # Iceberg: bytes in the files read
              "number of files read": "files_read",  # Parquet source: files read
              "size of files read": "bytes_in_files_read",  # Parquet source: bytes read
              "number of output rows": "rows_out_of_scan"}  # rows leaving the scan
    out = {v: 0 for v in wanted.values()}  # all counters start at zero
    for q in sql:  # every SQL execution
        for node in q.get("nodes", []):  # every plan node
            if "Scan" not in node["nodeName"] or "lake.curated" in node["nodeName"]:  # only scans of the layout under test
                continue        # the products lookup is not part of the layout under test
            for m in node.get("metrics", []):  # the node's metrics
                if m["name"] in wanted:  # only the ones we track
                    out[wanted[m["name"]]] += _metric_value(m["value"])  # add the value to its counter
    out["tasks"] = sum(s["numTasks"] for s in stages)  # total tasks of the group
    return out  # the statistics
