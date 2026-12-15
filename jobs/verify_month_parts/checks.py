# The tables verify_month compares, with the timestamp column that scopes each to a month.
CHECKS = {   # table -> timestamp column that scopes a month (None = whole table)
    "events": "event_ts",  # raw events, scoped by event time
    "order_lines": "order_ts",  # order lines, scoped by order time
    "hourly_activity": "hour_start",  # hourly mart, scoped by hour
    "daily_category_activity": "activity_date",  # daily mart, scoped by day
    "promo_performance": None,  # promotion table is recomputed whole
    "promo_baseline_days": None,  # baseline days are recomputed whole
    "finance_corrections": None,  # corrections table is compared whole
}  # end of the table list
