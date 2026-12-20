# Runs the pipeline's SQL steps in order, each timed by `step`.
from __future__ import annotations  # lets annotations be evaluated lazily

import datetime as dt  # builds the boundary-hour timestamp

from kloudkart import config as C  # project constants (gateway clock-skew date)

from .common import step  # the timed SQL runner
from .sql_events_curated import curated  # curated events SQL
from .sql_events_view import raw_view  # unified raw events view SQL
from .sql_hourly import hourly  # hourly activity SQL
from .sql_orders_final import orders_final  # second half of the order-lines SQL
from .sql_orders_raw import orders_raw  # first half of the order-lines SQL
from .sql_promo_a import promo_a  # first half of the promotion report SQL
from .sql_promo_b import promo_b  # second half of the promotion report SQL
from .sql_reference import (  # reference tables, duplicate keys, arrival expression
    ARRIVAL,
    dup_keys,
    reference,
)


def run_steps(con, s, ns, rid, reps, lists):  # runs every step; lists = (legacy, platform, legacy orders, platform orders)
    """Runs every timed SQL step in order: reference, raw view, duplicates, events, orders, hourly, promotions."""
    leg, plat, oleg, oplat = lists  # the four file lists as SQL literals
    step(con, "reference", reference(s))  # products and promotions lookups
    step(con, "events_raw_view", raw_view(rid, reps, leg, plat, ARRIVAL))  # unified raw events view
    # Same algorithm as Spark (ADR-003): find duplicated ids on narrow keys,
    # then keep the first-arriving copy; no window over full-width rows.
    step(con, "event_duplicate_keys", dup_keys())  # table of duplicated event ids
    step(con, "events_curated_parquet", curated(ns))  # curated events written as Parquet
    lo = dt.datetime.combine(C.GATEWAY_SKEW_UNTIL + dt.timedelta(days=1), dt.time())  # start of the boundary hour
    step(con, "order_lines_curated_parquet",  # order lines: raw, clock fix, de-duplication, corrections
         orders_raw(ns, s, rid, reps, oleg, oplat, lo) + orders_final(ns, lo))  # the two halves of the SQL
    step(con, "hourly_activity", hourly(ns))  # hourly events and orders
    step(con, "promo_performance", promo_a() + promo_b(ns))  # promotion windows, baselines and the CSV
