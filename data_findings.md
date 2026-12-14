# Data findings: two years of Kloud Kart exports

Cohort `cohort_1`, history 2024-10-01 to 2026-09-30, generated into
`/home/jovyan/data/history` (9,229 clickstream files, 25 order exports, the
product catalogue, 74 promotions, Finance's list of 1,891 corrections).

Every number here comes from a job in this repository, run on the full
history inside the pinned Spark container:

| Evidence | Produced by | What it holds |
|---|---|---|
| `evidence/findings/prod/profile.json` | `make profile` (`jobs/profile_sources.py`) | the diagnosis queries, one section per finding, over the raw exports |
| `evidence/findings/prod/impact.json`, `impact_by_promo.csv` | `make impact` (`jobs/impact.py`) | each problem put back into the corrected history, one at a time, and every promotion's lift recomputed |
| `audit.reconciliation`, `audit.dq_results` | every build | row reconciliation and the quality gate, per run |
| `evidence/runs/prod/rebuild-20261214T122726Z-731b6d.json` | the published full rebuild | facts quoted below (row counts, outcomes) |
| `evidence/findings/prod/facts_for_docs.txt` | `make facts` (`jobs/facts_for_docs.py`) | seasons, weekdays, quarters and promotion statistics from the published tables |

## How "danger to the decision" is measured

Nana's decision is which promotions to run again. The figure that decides it
is the **retail revenue lift**: revenue in a promotion's window divided by the
mean of the same clock window on comparable ordinary days (same weekday, five
weeks either side, same season, no promotion, not a dark day), minus one,
with the one reseller account set aside (ADR-005).

`make impact` starts from the corrected history and reintroduces **one problem
at a time**, recomputing every promotion's lift with the same baseline days. A
problem is dangerous if it moves many promotions' lifts, moves them a lot, or
reorders them. All 74 promotions have comparable ordinary days (seven of them only one to
three; see "What could not be verified").

One result frames everything below: every promotion's revenue rose well above
its ordinary days (smallest retail lift +157 %, Black Friday 2024; flash sales
+368 % to +14,905 %). **No data problem flips a promotion from "worked" to "did
not work".** What the problems do is change *how much* each one worked and
therefore *which ones look best*, which is exactly what Nana is choosing on. The
analyst's script, with all of them at once, shares only **7 of its top 10**
promotions with the corrected top 10.

## Ranked findings

| Rank | ID | Problem | Promotions whose lift moves ≥ 5 points | Mean move | In-window revenue if uncaught |
|---:|---|---|---:|---:|---:|
| 1 | F-11 | One reseller account = 35.4 % of all revenue | 71 of 74 | 648 pts | +157.0 M GHS (+54 %) |
| 2 | F-03 | App orders stamped one hour late for 14 months | 47 of 74 | 293 pts | −34.5 M GHS (−12 %) |
| 3 | F-14 | Revenue is seasonal and weekday-shaped; the analyst has no baseline | (ranking) | | top-10 overlap 7 of 10 |
| 4 | F-08 | November 2025 exported twice | 9 of 74 | 71 pts | +28.0 M GHS (+10 %) |
| 5 | F-01 | Event names changed with the platform | 43 of 74 show zero views | | conversion undefined |
| 6 | F-10 | 11 % of lines still "pending"; 70 % in a month's last week | 12 promotions > 50 % pending | | up to ~9 % may yet reverse |
| 7 | F-09 | Finance's corrections: app discounts missing, plus bad rows | 1 of 74 | 246 pts on FS2603A | +0.17 M GHS |
| 8 | F-05 | Customer ids became text (`C` + 7 digits) | (enables F-11) | | |
| 9 | F-02 | Price units and the anonymous marker changed | 0 (revenue) | | |
| 10 | F-04 | 429,495 events re-sent | 0 | | funnel counts only |
| 11 | F-07 | Late arrivals cross month boundaries | 0 (full rebuild) | | month reprocess only |
| 12 | F-13 | Two dark days with no orders | baseline only | | |
| 13 | F-15 | 8,843 micro-batch files | 0 | | speed only |

"Points" are percentage points of lift: a lift of +1,100 % that becomes +1,382 %
moved 282 points. Lifts are large because a two-hour flash sale is compared
with the same two hours of an ordinary day.

---

### F-11 One reseller account dominates revenue (rank 1)

**What.** Customer `100001` (all in Ho) placed 35,637 order lines totalling 3.9 M units and
2.25 bn GHS: **35.4 % of all net revenue** in the history, with a median of 110
units per line. No other customer's median reaches 10 (the rule selects exactly
this account), and none comes close: the next largest holds 0.10 % of net revenue.

**Detected.** `profile.json → top_customers_by_net_revenue`; median line
quantity per customer (`marts.bulk_buyers`, threshold ≥ 10).

**Effect if uncaught.** Its orders arrive a few a day at random hours, each worth
hundreds of ordinary orders. One landing inside a two-hour window, or on one of
that window's baseline days, swings the lift more than the promotion does. Put
back in, it moves **71 of 74** promotions' lifts by 5 points or more (mean 648
points), in both directions: FS2601C rises from +12,169 % to +15,721 %, FS2601A
falls from +2,664 % to +526 %. Across the 74 windows it adds 157.0 M GHS (+54 %)
of revenue.

**Handled.** Kept as real revenue (it is), reported separately: every mart
row carries `bulk_orders` / `bulk_net_ghs`; promotion lift is headlined
without it (`retail_net_lift`) and also given with it (`net_lift`). Rule:
median line quantity ≥ 10, which selects exactly this account.

### F-03 Payment gateway clock: app orders an hour late (rank 2)

**What.** From 2025-03-01 to 2026-04-30, every **app** order's `order_ts` is one
hour later than the purchase it records: 1,271,403 lines in 723,063 orders.
Web and WhatsApp are unaffected; app orders before and after are unaffected.

**Detected.** Every order has purchase events. The order follows its last
purchase event by 5–59 s on every channel and month, except app orders in this
window, where the gap is 3,605–3,659 s. `profile.json →
order_minus_purchase_event_seconds_by_month_channel`. After the fix the gate
check `order_ts_within_2_min_of_purchase_event` passes for every order.

**Effect if uncaught.** Two-hour flash windows lose the app orders of their
first hour and gain the hour after the sale. 47 promotions' lifts move ≥ 5 points
(mean 293 points). In-window revenue falls 34.5 M GHS (12 %). FS2510A reads
+11,244 % instead of +14,905 %.

**Handled.** `transform.read_orders` subtracts 3,600 s from app orders whose
recorded date (less an hour) falls in the window, keeping the recorded value in
`order_ts_recorded` and the shift in `ts_correction_seconds`. The boundary
hour is ambiguous (an order recorded 2026-05-01 00:30 could be a late-evening
order from the last broken day or a just-after-midnight order from the first
fixed day); 69 such orders are settled from their own purchase events (27 of them
turn out to have been recorded correctly)
(`resolve_skew_boundary`, test `test_skew_boundary_hour_is_settled_by_purchase_events`).

### F-14 Seasons and weekdays: the analyst has no baseline (rank 3)

**What.** Ordinary-day retail revenue (no promotion, not dark), from
`marts.daily_category_activity`:

| | days | mean retail revenue / day |
|---|---:|---:|
| normal | 594 | 4.71 M GHS |
| 1–24 December | 43 | 6.86 M GHS (+46 %) |
| 1–10 January | 18 | 3.56 M GHS (−24 %) |
| Sunday … Saturday (normal season) | | 4.12 M … 5.44 M GHS (Sat +32 % over Sun) |
| Q4 2024 → Q3 2026 | | 4.29 M → 5.66 M GHS (+32 % growth) |

**Effect if uncaught.** The analyst reports raw revenue inside each window:
long, site-wide and December windows win by construction. Ranked by window
revenue, its top 10 shares 7 promotions with the top 10 by lift; a flash sale
(FS2608B) comes first, and the two Black Fridays (lift +157 % and +159 %, the
smallest of all) rank second and tenth.

**Handled.** Baseline = same weekday, ±5 weeks (follows the trend), same
season, excluding promotion and dark days. Which days were used, per
promotion: `marts.promo_baseline_days`.

### F-08 November 2025 exported twice (rank 4)

**What.** The order system re-exported November 2025 on 2026-01-05: 220,811
lines that were already in the 2025-12-02 export. No money field differs;
31,012 statuses moved on (pending → delivered 28,123, → cancelled 1,751,
→ returned 1,138). 9.3 % of lines that were pending ended cancelled or
returned.

**Detected.** `(order_id, line_no)` is unique within an export but not across
exports; `profile.json → order_line_copies`, `reexport_status_transitions`.

**Effect if uncaught.** November's revenue counts twice: in the November windows and in the
baselines of promotions up to five weeks either side. 9 promotions' lifts move
≥ 5 points (FS2511C +3,395 % → +4,864 %); +28.0 M GHS in windows.

**Handled.** One row per `(order_id, line_no)`; the latest export wins
(`dedupe_order_lines`), `export_copies` keeps the count. Reconciled:
5,310,290 raw lines = 5,089,479 curated + 220,811 superseded copies.

### F-01 Event names changed with the platform (rank 5)

**What.** The old storefront (to 2025-07-12) writes `page_view` / `cart_add`;
the new platform (from 2025-07-13) writes `view` / `add_to_cart`. `purchase`,
`search` and `wishlist` are unchanged.

**Detected.** `profile.json → event_types_by_platform`; contract per platform
(`kloudkart/schemas.py`).

**Effect if uncaught.** Any funnel that counts `page_view` sees **zero views
for all 43 promotions on the new platform** (of 74) and divides purchases by
zero; the analyst's `view_to_buy` is empty for every promotion since July 2025.
Revenue is unaffected (it comes from orders).

**Handled.** One vocabulary (`view`, `cart_add`, …) with the original kept in
`source_event_type`; an unknown event type is quarantined, never dropped. The
gate check `views_share_of_events` (warn) would collapse if a vocabulary
changed again.

### F-10 Pending statuses (rank 6)

**What.** 554,092 lines (10.9 %, 698 M GHS) are still `pending` in the last
export that covers them. The share is ~0.5 % on the first day of a month and
about 70 % on its last six days: each month is exported on the 2nd of the next,
before late orders are delivered.

**Effect.** Pending revenue is booked (most of it will deliver), but 9.3 % of
pending lines that were later re-exported ended cancelled or returned (F-08).
Twelve promotions held in the last week of a month have more than half their
window revenue pending, so their figures may still fall by up to ~9 %.

**Handled.** Counted as booked; every mart row carries `pending_net_ghs`, every
promotion its `pending_share`, and order lines `status_is_final`. The memo lists
the twelve as provisional.

### F-09 Finance's corrections (rank 7)

**What.** 1,891 rows. 1,886 say "promo discount not recorded on app orders" for
FS2603A: app orders in that flash sale were exported with a zero discount.
1,884 distinct lines, 347,812.51 GHS of discount. Two rows are exact
duplicates (KK-2978815/1, KK-2978437/1). Five rows ("customer complaint refund",
1,136 GHS) name order lines that do not exist.

**Detected.** Joining the list to the order lines; `profile.json →
corrections_summary`, `corrections_exact_duplicate_rows`,
`promo_window_discounted_share_by_channel` (FS2603A: 85 % of web lines
discounted, 0 % of app lines; every other promotion's channels are within 3
points).

**Effect if uncaught.** FS2603A's revenue is overstated by the missing
discount: lift +2,298 % instead of +2,052 %, 0.17 M GHS in the window (part of the
corrected lines fall in Finance's list outside the two hours).

**Handled.** Every row gets one outcome in `curated.finance_corrections`
(applied 1,884 · duplicate_in_file 2 · no_matching_order_line 5); applied by
MERGE, with the exported value kept in `discount_ghs_exported`, the reason, date
and run on the line (migration M002), and `finance-2026-09-18-before/after`
tags for time travel. The five orphans are a warning for Finance to follow up,
not an error.

### F-05 Customer id format (rank 8)

**What.** Order exports from 2025-08-02 write `customer_id` as text, `C` + seven
digits (`C0100001`), where earlier exports wrote the number (`100001`).

**Effect if uncaught.** The same customer becomes two. The reseller's platform
orders would no longer group with its old ones (its median and its share
change), and a mixed-type column breaks or silently stringifies the analyst's
concatenation.

**Handled.** Contract per export system; `^C(\d{7})$` → bigint; anything else
quarantined (`invalid_customer_id`). Test
`test_platform_customer_ids_are_numeric_and_bad_ones_quarantined`.

### F-02 Price units and the anonymous marker (rank 9)

**What.** New-platform events carry `price_pesewas` (integer) instead of
`price_ghs` (float), and mark anonymous shoppers `customer_id = 0` instead of
NULL. 33.8 M events are anonymous (31 % on both platforms).

**Effect if uncaught.** Event prices 100× too high from July 2025, and
"customer 0" becomes the largest customer by far. Promotion revenue is
unaffected (it comes from orders, always in cedis).

**Handled.** `price_ghs` = pesewas / 100 as decimal; 0 → NULL. Gate check
`event_price_within_list_price_band`: 99.95 % of priced events show 50–100 % of
list price.

### F-04 Re-sent events (rank 10)

**What.** `clickstream/ingest_date=2026-02-16/part-00001-resend.parquet` re-sends
429,495 events first delivered 9–13 February 2026. Every copy is identical
(same payload hash); none conflict.

**Effect if uncaught.** Funnel counts for 9–13 February inflated; no
promotion window falls in those days and order revenue is unaffected, so 0
promotion figures move.

**Handled.** De-duplicated on `event_id`, keeping the first arrival;
`copies_received` records the count. Copies that differ would stop the run
(`raise_error`, tests `test_*refuses_conflicting_copies`). Reconciled:
107,923,388 raw = 107,493,893 curated + 429,495 copies.

### F-07 Late arrivals (rank 11)

**What.** Platform events arrive up to 7 days after they happen (62.9 M on the
day, 7.9 M a day late, 124 a week late); 503,672 events sit in a later month's
folder than the month they happened in, 158,061 of them legacy events filed
under the next month.

**Effect if uncaught.** None for a full rebuild. A one-month reprocess that read
only its own month's folders would lose the end of the month.

**Handled.** A month reads its own folders plus 10 days after month end
(`ARRIVAL_LATENESS_DAYS`); the gate check `arrival_lateness_within_window` stops
a run if anything arrives later than that.

### F-13 Dark days (rank 12)

**What.** 2025-07-12 and 2025-07-13, between the two platforms: no orders, 269
stray view events from sessions that crossed midnight.

**Effect if uncaught.** As baseline days they would pull a promotion's baseline
down and its lift up. No promotion's baseline uses them now; the rule matters
for any future comparison.

**Handled.** Excluded from baselines (`config.DARK_DAYS`); the completeness
check accepts them and warns on any other day without events.

### F-15 Micro-batch files (rank 13, speed only)

12.58 M platform events arrive in **8,843 files** of 33.6 KB median, beside
386 daily and monthly files. Reading them costs file opens, not bytes;
`file_attributes` broadcasts each file's lineage once instead of parsing the
path per row, and the curated events table holds 30 files of ~59 MB (runtime_report.md).

---

## Row reconciliation

Every raw row is accounted for on every run (`audit.reconciliation`; the run
fails if `unexplained` is not 0). The Parquet footers' row counts are checked
against the rows Spark read, in total per source, before anything is written.

| Source | Raw rows (footers) | Curated | Duplicates removed | Quarantined | Unexplained |
|---|---:|---:|---:|---:|---:|
| clickstream | 107,923,388 | 107,493,893 | 429,495 (F-04) | 0 | 0 |
| order exports | 5,310,290 | 5,089,479 | 220,811 (F-08) | 0 | 0 |
| products | 1,200 | 1,200 | | | |
| promotions | 74 | 74 | | | |
| Finance corrections | 1,891 | 1,884 applied | 2 duplicate rows | 5 no matching line | 0 |

Cross-checks: 5,089,479 purchase events = 5,089,479 order lines; every order
has purchase events (`orders_have_purchase_events`); no order line's price
differs from the catalogue except FREEGIFT lines (`order_unit_price_matches_catalogue`).

The quarantine is empty for this history. Its rules (missing or unknown
product, unknown event type, event dated after its file arrived, before the
history began, purchase without an order id, negative price, malformed
customer id) exist for the exports still to come; the ones most likely to
fire are pinned by tests in `tests/`.

## What looked wrong but isn't

| | Looks like | Is | Evidence |
|---|---|---|---|
| D-1 | 10,773 order lines priced 0 with promo code `FREEGIFT` | gifts: the only lines whose price differs from the catalogue | `profile.json → free_gift_lines`, `unit_price_matches_catalogue` |
| D-2 | Lagos, Nigeria among Ghanaian cities (254,935 lines, 6th largest) | real cross-border customers: same mean line value (832 vs 824–833 GHS), quantity (1.39), cancellation (5.3 %) and app share (43 %) as every Ghanaian city (Ho only differs because it holds the reseller's lines; without them 830 GHS) | `profile.json → cities`; curated order lines |
| D-3 | 6.75 M search events with no product and no price | a search has no product | `searches_without_product` |
| D-4 | 32 products sold up to 543 days before their catalogue launch date (1,864 events, 403 order lines) | every one of the 403 lines is a zero-price `FREEGIFT`: products are seeded as gifts before launch. No revenue, prices otherwise match | curated events/order lines joined to `launched_on` |
| D-5 | Old-storefront timestamps carry no time zone | Accra is UTC+0 all year; naive local = UTC | F-06 in `transform.read_clickstream` |
| D-6 | 113 events dated 2024-09-30, before the history | sessions that started that evening and ran past midnight | F-12, `before_history` keeps them |
| D-7 | 470 events dated 2026-10-01, after the history | the same at the other end | reconciliation month 2026-10 |
| D-8 | One product = 13.5 % of all events | a genuinely popular product (it skews tasks, not numbers) | `top_products_share_of_events` |
| D-9 | Overlapping promotions | none overlap | `overlapping_promotions` = [] |
| D-10 | Promotion times "local" | Accra local = UTC | promotions.csv |
| D-11 | 70 % pending at month end | export timing (F-10), not bad data | `pending_share_by_day_of_month` |
| D-12 | The re-export changes 31,012 statuses | the order lifecycle moving on; latest is right | F-08 |

## What could not be verified

* **Every promotion has at least one comparable ordinary day**, but **seven have
  only 1–3** (December and early January, where the season's same-weekday days
  are mostly promotion days); their lifts carry more uncertainty
  (`baseline_days`, `retail_net_z`).
* **Pending revenue** (F-10): twelve promotions' figures rest mostly on
  statuses that may still change.
* **The five orphan corrections** (1,136 GHS) refer to order lines that are not
  in any export: either Finance mistyped them or the exports miss orders.
  Nothing in the data can tell which.
