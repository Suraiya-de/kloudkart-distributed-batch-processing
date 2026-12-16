# Finds the raw export files and formats the four per-source file lists for the SQL.
from __future__ import annotations  # lets annotations be evaluated lazily

import time  # times the contract discovery

from kloudkart import contracts  # the same file discovery the Spark pipeline uses

from .common import TIMINGS, lst  # timing log and list formatter


def discover_inputs(s):  # returns the DuckDB list literals: legacy and platform events, legacy and platform orders
    """Finds raw clickstream and order files; returns SQL file lists for legacy and platform events and orders."""
    t = time.time()  # start of the discovery
    ev_files = contracts.discover(s.clickstream_dir, "clickstream")  # all clickstream files
    or_files = contracts.discover(s.orders_dir, "orders")  # all order files
    TIMINGS.append({"step": "contracts", "seconds": round(time.time() - t, 2)})  # record the discovery time
    leg = lst(contracts.files_for(ev_files, "clickstream/legacy"))  # legacy clickstream files
    plat = lst(contracts.files_for(ev_files, "clickstream/platform"))  # platform clickstream files
    oleg = lst(contracts.files_for(or_files, "orders/legacy"))  # legacy order files
    oplat = lst(contracts.files_for(or_files, "orders/platform"))  # platform order files
    return leg, plat, oleg, oplat  # the four SQL list literals
