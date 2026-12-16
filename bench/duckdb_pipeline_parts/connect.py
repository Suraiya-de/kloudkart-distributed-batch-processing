# Opens the DuckDB connection with the memory, thread, spill and time-zone settings of this run.
from __future__ import annotations  # lets annotations be evaluated lazily

import duckdb  # the single-machine engine


def connect(ns, spill):  # returns a configured in-memory DuckDB connection
    """Opens an in-memory DuckDB connection with the run's memory cap, threads, spill folder and UTC time zone set."""
    con = duckdb.connect()  # a fresh in-memory database
    con.execute(f"SET memory_limit = '{ns.memory_limit}'")  # cap on memory use
    con.execute(f"SET threads = {ns.threads}")  # number of worker threads
    con.execute(f"SET temp_directory = '{spill}'")  # where DuckDB spills when memory runs out
    con.execute(f"SET max_temp_directory_size = '{ns.max_spill}'")  # fail rather than fill the disk
    con.execute("SET TimeZone = 'UTC'")  # all timestamps are handled in UTC
    con.execute("SET preserve_insertion_order = false")  # lets DuckDB use less memory on large outputs
    return con  # the ready connection
