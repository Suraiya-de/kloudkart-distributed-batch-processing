# Frame builders for the mart tests: an hourly activity table and a promotion-performance table.

from decimal import Decimal  # exact decimal money amounts

D0 = Decimal("0.00")  # a zero amount with two decimals, reused to fill unused money columns


def _hour(spark, rows):  # builds an hourly activity frame from short (hour, category, views, orders, net) rows
    """Builds an hourly activity DataFrame from short rows, filling the other measure columns with zeros."""
    cols = ["hour_start", "category", "views", "searches", "cart_adds", "wishlists",  # identity and event counters
            "purchase_events", "orders", "bulk_orders", "units", "gross_ghs", "discount_ghs",  # order counters and money
            "net_ghs", "bulk_net_ghs", "returned_net_ghs", "pending_net_ghs"]  # remaining money columns
    full = []  # one full row per short row
    for hour, category, views, orders, net in rows:  # each short row names only the columns the tests care about
        money = Decimal(net)  # gross and net are equal in these tests (no discount)
        by_name = {"hour_start": hour, "category": category, "views": views, "searches": 0, "cart_adds": 0,
                   "wishlists": 0, "purchase_events": 0, "orders": orders, "bulk_orders": 0, "units": orders,
                   "gross_ghs": money, "discount_ghs": D0, "net_ghs": money, "bulk_net_ghs": D0,
                   "returned_net_ghs": D0, "pending_net_ghs": D0}  # every column named, so no zero is anonymous
        full.append(tuple(by_name[c] for c in cols))  # values in schema order
    schema = ("hour_start timestamp, category string, views long, searches long, "  # schema text, identity and counters
              "cart_adds long, wishlists long, purchase_events long, orders long, "  # more counters
              "bulk_orders long, units long, gross_ghs decimal(38,2), discount_ghs decimal(38,2), "  # order counters, money
              "net_ghs decimal(38,2), bulk_net_ghs decimal(38,2), "  # net money columns
              "returned_net_ghs decimal(38,2), pending_net_ghs decimal(38,2)")  # returned and pending money
    return spark.createDataFrame(full, schema).select(*cols)  # builds the frame and fixes the column order


def _perf(spark, rows):  # promo_performance rows with only what grade_promotions reads
    """Builds a promotion-performance DataFrame from short tuples for the grading tests."""
    schema = ("promo_code string, baseline_days int, retail_net_ghs decimal(38,2), "  # promotion id, baseline length, revenue
              "net_ghs decimal(38,2), bulk_net_ghs decimal(38,2), "  # total and bulk revenue
              "base_retail_net_ghs double, base_retail_net_sd double, "  # baseline mean and spread
              "pending_share double, corrections_applied long")  # unsettled share and correction count
    return spark.createDataFrame(  # builds the frame from the short rows below
        [(c, n, Decimal(r), Decimal(r), D0, b, sd, p, k) for c, n, r, b, sd, p, k in rows], schema)  # expands each row
