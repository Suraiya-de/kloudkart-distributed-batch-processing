# Builds the result row of a run, prints it, appends it to the results file and stops the Spark session.
import datetime as dt  # timestamp of the run
import json  # the row is stored as JSON
import os  # creates the output folder

from .settings import OUT  # results file path


def record(spark, ns, files, read_rows, n_dups, written, total_s, scan_s, write_s, seen) -> int:  # stores one run, returns 0
    """Prints one run's result row, appends it to the results file, stops Spark and returns 0."""
    row = {"replicas": ns.replicas, "scope": ns.scope or "full", "scan_only": ns.scan_only,  # what was run
           "app_id": spark.sparkContext.applicationId,  # Spark application id, for the history server
           "files": len(files), "raw_rows_read": read_rows, "duplicate_ids": n_dups,  # input and duplicates
           "rows_written": written, "seconds_total": round(total_s, 1),  # output rows and total time
           "seconds_key_scan": round(scan_s, 1), "seconds_write": round(write_s, 1) if write_s is not None else None,  # phase times
           "min_free_disk_gb": seen.get("min_free_gb"),  # lowest free disk observed by the watchdog
           "taken_at": dt.datetime.now(dt.UTC).isoformat(timespec="seconds")}  # UTC timestamp
    print(json.dumps(row))  # show the row
    os.makedirs(os.path.dirname(OUT), exist_ok=True)  # make sure the results folder exists
    with open(OUT, "a") as f:  # append to the results file
        f.write(json.dumps(row) + "\n")  # one JSON row per run
    spark.stop()  # release the Spark session
    return 0  # success
