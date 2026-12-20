# Mart tests: the daily roll-up is the sum of its hours with promotion flags, and the bulk-buyer rule.

import datetime as dt  # builds hour and promotion timestamps
from decimal import Decimal  # exact decimal money amounts

from helpers_marts import _hour  # builds an hourly activity frame

from kloudkart import marts  # the mart functions under test


def test_daily_is_sum_of_hours_and_flags_promotion_days(spark):  # daily totals and promotion flags
    """Proves daily rows sum their hours and flag promotion days, including days covered by an all-category promo."""
    d1, d2 = dt.datetime(2026, 9, 1), dt.datetime(2026, 9, 2)  # two consecutive days at midnight
    hourly = _hour(spark, [  # hourly rows: (hour, category, views, orders, net)
        (d1, "Fashion", 10, 1, "5.00"), (d1.replace(hour=13), "Fashion", 5, 2, "7.50"),  # Fashion on day 1, two hours
        (d1, "Groceries", 3, 0, "0.00"), (d1, "ALL", 13, 1, "5.00"),  # Groceries and the ALL rollup on day 1
        (d1.replace(hour=13), "ALL", 5, 2, "7.50"),  # the ALL rollup for the afternoon hour
        (d2, "Fashion", 1, 0, "0.00"), (d2, "Groceries", 1, 0, "0.00"), (d2, "ALL", 2, 0, "0.00"),  # day 2 rows
    ])  # end of the hourly rows
    promos = spark.createDataFrame(  # the promotion windows
        # A Fashion flash sale on day 1 and a site-wide day sale that ends at
        # midnight exactly (end is exclusive, so day 3 is not touched).
        [("Fashion", dt.datetime(2026, 9, 1, 19), dt.datetime(2026, 9, 1, 21)),  # Fashion flash sale in the evening
         ("Fashion", dt.datetime(2026, 9, 1, 10), dt.datetime(2026, 9, 1, 12)),  # Fashion flash sale in the morning
         ("ALL", dt.datetime(2026, 9, 2), dt.datetime(2026, 9, 3))],  # site-wide sale for all of day 2
        "category string, starts_at timestamp, ends_at timestamp")  # schema of the promotion windows

    out = {(r["activity_date"].isoformat(), r["category"]): r  # indexes result rows by (date text, category)
           for r in marts.daily_category_activity(hourly, promos, None, "run").collect()}  # runs the daily roll-up

    assert len(out) == 6                       # one row per day x category, no fan-out
    f1 = out[("2026-09-01", "Fashion")]  # the Fashion row of day 1
    assert (f1["views"], f1["orders"], f1["net_ghs"]) == (15, 3, Decimal("12.50"))  # the two hours are summed
    assert f1["had_promotion"] is True  # Fashion had a flash sale on day 1
    assert out[("2026-09-01", "Groceries")]["had_promotion"] is False  # Groceries had none on day 1
    assert out[("2026-09-01", "ALL")]["had_promotion"] is True  # the ALL row inherits the Fashion promotion
    assert out[("2026-09-02", "Groceries")]["had_promotion"] is True   # site-wide sale
    assert ("2026-09-03", "ALL") not in out  # the exclusive end keeps day 3 out


def test_bulk_buyer_is_median_quantity_ten_or_more(spark):  # a bulk buyer has a median line quantity of at least ten
    """Proves a customer counts as a bulk buyer only when the median line quantity is ten or more."""
    lines = spark.createDataFrame(  # order lines per customer
        [(1, 110), (1, 2), (1, 150), (2, 1), (2, 30), (2, 1)],  # customer 1 median 110, customer 2 median 1
        "customer_id long, quantity int")  # schema of the lines
    assert [r["customer_id"] for r in marts.bulk_buyers(lines).collect()] == [1]  # only customer 1 qualifies
