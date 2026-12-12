"""Unit tests for the marts: the daily roll-up (M001) and the bulk-buyer rule."""

import datetime as dt
from decimal import Decimal

from kloudkart import marts

D0 = Decimal("0.00")


def _hour(spark, rows):
    cols = ["hour_start", "category", "views", "searches", "cart_adds", "wishlists",
            "purchase_events", "orders", "bulk_orders", "units", "gross_ghs", "discount_ghs",
            "net_ghs", "bulk_net_ghs", "returned_net_ghs", "pending_net_ghs"]
    full = [(h, c, v, 0, 0, 0, 0, o, 0, o, Decimal(n), D0, Decimal(n), D0, D0, D0)
            for h, c, v, o, n in rows]
    schema = ("hour_start timestamp, category string, views long, searches long, "
              "cart_adds long, wishlists long, purchase_events long, orders long, "
              "bulk_orders long, units long, gross_ghs decimal(38,2), discount_ghs decimal(38,2), "
              "net_ghs decimal(38,2), bulk_net_ghs decimal(38,2), "
              "returned_net_ghs decimal(38,2), pending_net_ghs decimal(38,2)")
    return spark.createDataFrame(full, schema).select(*cols)


def test_daily_is_sum_of_hours_and_flags_promotion_days(spark):
    d1, d2 = dt.datetime(2026, 9, 1), dt.datetime(2026, 9, 2)
    hourly = _hour(spark, [
        (d1, "Fashion", 10, 1, "5.00"), (d1.replace(hour=13), "Fashion", 5, 2, "7.50"),
        (d1, "Groceries", 3, 0, "0.00"), (d1, "ALL", 13, 1, "5.00"),
        (d1.replace(hour=13), "ALL", 5, 2, "7.50"),
        (d2, "Fashion", 1, 0, "0.00"), (d2, "Groceries", 1, 0, "0.00"), (d2, "ALL", 2, 0, "0.00"),
    ])
    promos = spark.createDataFrame(
        # A Fashion flash sale on day 1 and a site-wide day sale that ends at
        # midnight exactly (end is exclusive, so day 3 is not touched).
        [("Fashion", dt.datetime(2026, 9, 1, 19), dt.datetime(2026, 9, 1, 21)),
         ("Fashion", dt.datetime(2026, 9, 1, 10), dt.datetime(2026, 9, 1, 12)),
         ("ALL", dt.datetime(2026, 9, 2), dt.datetime(2026, 9, 3))],
        "category string, starts_at timestamp, ends_at timestamp")

    out = {(r["activity_date"].isoformat(), r["category"]): r
           for r in marts.daily_category_activity(hourly, promos, None, "run").collect()}

    assert len(out) == 6                       # one row per day x category, no fan-out
    f1 = out[("2026-09-01", "Fashion")]
    assert (f1["views"], f1["orders"], f1["net_ghs"]) == (15, 3, Decimal("12.50"))
    assert f1["had_promotion"] is True
    assert out[("2026-09-01", "Groceries")]["had_promotion"] is False
    assert out[("2026-09-01", "ALL")]["had_promotion"] is True
    assert out[("2026-09-02", "Groceries")]["had_promotion"] is True   # site-wide sale
    assert ("2026-09-03", "ALL") not in out


def test_bulk_buyer_is_median_quantity_ten_or_more(spark):
    lines = spark.createDataFrame(
        [(1, 110), (1, 2), (1, 150), (2, 1), (2, 30), (2, 1)],
        "customer_id long, quantity int")
    assert [r["customer_id"] for r in marts.bulk_buyers(lines).collect()] == [1]
