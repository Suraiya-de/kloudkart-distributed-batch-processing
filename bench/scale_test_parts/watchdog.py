# Disk watchdog thread: cancels every Spark job if the free disk space falls below the floor.
import threading  # the watchdog runs in a background thread

from kloudkart.runtime import (  # the floor and the free-space probe
    MIN_FREE_WHILE_RUNNING_GB,
    free_gb,
)


def disk_watchdog(spark, seen: dict) -> threading.Event:  # as RunContext's: cancel every job if free disk falls below the floor
    """Starts a background disk guard and returns an Event that the caller sets to stop it."""
    stop = threading.Event()  # set by the caller to end the watchdog

    def watch():  # thread body: check the disk every five seconds
        """Checks free disk every five seconds, records the lowest value, and cancels all Spark jobs if it gets too low."""
        while not stop.wait(5):  # wait 5 s, or leave the loop once stop is set
            free = free_gb()  # free disk space now
            seen["min_free_gb"] = round(min(free, seen.get("min_free_gb", free)), 1)  # keep the lowest value seen
            if free < MIN_FREE_WHILE_RUNNING_GB:  # below the hard floor
                print(f"DISK GUARD: {free:.1f} GB free, cancelling", flush=True)  # tell the operator
                spark.sparkContext.cancelAllJobs()  # stop everything to protect the host disk
                return  # the watchdog's work is done
    threading.Thread(target=watch, daemon=True).start()  # start the watcher without blocking exit
    return stop  # the caller sets this event when the run ends
