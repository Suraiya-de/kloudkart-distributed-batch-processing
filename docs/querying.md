# Querying the curated history (for Adwoa)

Open JupyterLab (`http://localhost:8888`, token in `.env`), start a notebook and:

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.config("spark.sql.session.timeZone", "UTC").getOrCreate()
q = lambda sql: spark.sql(sql).toPandas()
```

All times are Ghana time (= UTC, no daylight saving). Revenue is in cedis.

## The tables you will use

| Table | One row per | Use it for |
|---|---|---|
| `lake.marts.daily_category_activity` | day x category (+ `ALL`) | trends, "last 90 days by day and category" |
| `lake.marts.hourly_activity` | hour x category (+ `ALL`) | intraday questions, promotion windows |
| `lake.marts.promo_performance` | promotion | how each promotion did against ordinary days |
| `lake.marts.promo_baseline_days` | promotion x comparison day | which days a promotion was compared with |
| `lake.curated.events` | storefront event | anything about shopper behaviour |
| `lake.curated.order_lines` | order line | anything about orders and revenue |

Definitions that matter:

* **Revenue net of discount** (`net_ghs`) = quantity x unit price - discount, for
  delivered and pending lines. Cancelled lines are excluded; returned lines are
  kept apart in `returned_net_ghs`.
* `event_type` is one vocabulary for both storefront platforms:
  `view, search, cart_add, wishlist, purchase` (the old site said `page_view`,
  the new one `add_to_cart`; both are mapped).
* `customer_id` is NULL for anonymous shoppers on both platforms.
* `bulk_*` columns isolate the one reseller account (median 110 units per line,
  36 % of all revenue); `retail_net_ghs` excludes it.
* Lines with `status_is_final = false` were still `pending` in the last export.

## Examples

Last 90 days by day and category:

```sql
SELECT activity_date, category, views, orders, net_ghs
FROM lake.marts.daily_category_activity
WHERE activity_date >= date_sub(DATE'2026-09-30', 89) AND category <> 'ALL'
ORDER BY activity_date, category
```

Conversion by device in the last 90 days, straight from the events:

```sql
SELECT device,
       count_if(event_type = 'view')     AS views,
       count_if(event_type = 'purchase') AS purchases
FROM lake.curated.events
WHERE event_ts >= TIMESTAMP'2026-07-03 00:00:00'      -- prunes to the last 4 monthly partitions
GROUP BY device
```

Filter on `event_ts` / `order_ts` (or `event_date` / `order_date`): the tables
are partitioned on them, so a date filter reads only the days asked for.

Promotions, best retail lift first:

```sql
SELECT promo_code, category, starts_at, discount_pct, baseline_days,
       round(retail_net_lift * 100, 1) AS retail_lift_pct,
       round(incremental_retail_net_ghs) AS extra_revenue_ghs,
       round(discount_ghs) AS discount_given_ghs
FROM lake.marts.promo_performance
ORDER BY retail_net_lift DESC
```

## Finance corrections: before and after (time travel)

The table is tagged on both sides of every application of Finance's list:

```sql
-- what the figures said before the corrections
SELECT sum(net_ghs) FROM lake.curated.order_lines VERSION AS OF 'finance-2026-09-18-before'
WHERE order_ts BETWEEN '2026-03-01' AND '2026-04-01';
-- and after
SELECT sum(net_ghs) FROM lake.curated.order_lines VERSION AS OF 'finance-2026-09-18-after'
WHERE order_ts BETWEEN '2026-03-01' AND '2026-04-01';
-- which lines, and why
SELECT order_id, line_no, discount_ghs_exported, discount_ghs, correction_reason
FROM lake.curated.order_lines WHERE correction_reason IS NOT NULL;
-- every row of Finance's list and what became of it
SELECT outcome, count(*) FROM lake.curated.finance_corrections GROUP BY outcome;
```

Any earlier published state is also reachable by time:
`... FOR TIMESTAMP AS OF '2026-12-12 09:00:00'` (snapshots are kept 7 days; the
Finance tags for 10 years).

## Is what I see complete?

```sql
SELECT * FROM lake.audit.runs ORDER BY started_at DESC LIMIT 5;  -- last runs, status
SELECT source, stage, sum(rows) FROM lake.audit.reconciliation
WHERE ingest_run_id = '<run id>' GROUP BY 1, 2;                -- unexplained must be 0
```

## Keeping your own queries fast

* Filter on time with a range (`event_ts >= '2026-07-01' AND event_ts < '2026-10-01'`),
  not with a function of the column (`date_format(event_ts, ...) = ...`): the range
  lets the table skip every month you did not ask for.
* One product carries ~13 % of all events. Joining events to anything keyed on
  `product_id` (or order lines on `customer_id`, where one bulk buyer dominates)
  through a shuffle sends all of that product's rows to one task. Join lookups
  with a broadcast hint instead: `SELECT /*+ BROADCAST(p) */ ... JOIN
  lake.curated.products p USING (product_id)`. Measured: 2x faster and no
  straggler (decisions/ADR-004).
