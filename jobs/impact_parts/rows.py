# Builds one dict per promotion holding every variant's in-window figure and baseline mean.
from .hourly_events import hourly_event_variants  # hourly event variants
from .hourly_revenue import hourly_revenue_variants  # hourly revenue variants
from .variants import EVENT_VARIANTS, REVENUE_VARIANTS  # variant names
from .window import window_figures  # per-promotion window sums


def promo_rows(spark, s) -> list[dict]:  # one dict per promotion, ordered by start time
    """Returns one dict per promotion, in start order, with each variant's in-window figure and baseline-day mean."""
    lines = spark.table(s.table("order_lines"))  # corrected order lines
    events = spark.table(s.table("events"))  # curated events
    perf = spark.table(s.table("promo_performance"))  # published promotion figures
    bdays = spark.table(s.table("promo_baseline_days")).select("promo_code", "baseline_date")  # comparable ordinary days

    rev = hourly_revenue_variants(lines).cache()  # hourly revenue per variant, kept in memory
    evs = hourly_event_variants(events).cache()  # hourly events per variant, kept in memory
    fr = window_figures(spark, rev, REVENUE_VARIANTS, perf, bdays)  # revenue windows per promotion
    fe = window_figures(spark, evs, EVENT_VARIANTS, perf, bdays)  # event windows per promotion
    meta = perf.select("promo_code", "promo_name", "category", "kind", "starts_at",  # promotion descriptors
                       "retail_net_lift", "retail_net_z")  # and its published lift figures
    rows = [r.asDict() for r in meta.join(fr, "promo_code").join(fe, "promo_code")  # joins descriptors and both sets of figures
            .orderBy("starts_at").collect()]  # in start order, as dicts
    for r in rows:  # each promotion
        for k, v in list(r.items()):  # each field
            if hasattr(v, "isoformat"):  # dates and timestamps
                r[k] = v.isoformat()  # become ISO strings so they can be written as JSON
    return rows  # the promotion rows
