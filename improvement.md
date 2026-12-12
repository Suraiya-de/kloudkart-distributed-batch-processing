# Improvement beyond the brief: a lift range and a trust grade for every promotion

## The problem it solves

`marts.promo_performance` gives Nana one number per promotion: the retail lift.
One number reads as settled, and several of them are not:

* **Revenue still moving.** At least 12 of the 74 promotions have more than a quarter of
  their in-window revenue in orders that are still `pending` at export time.
  When those orders are delivered, cancelled or returned, the lift changes.
  The re-export of November 2025 showed how much: 31,007 lines changed status
  between two exports of the same month (data_findings F-08).
* **"Normal" is a guess.** A lift is "this window against the same clock window
  on comparable ordinary days" (ADR-005). 5 promotions have fewer than
  four such days (holiday seasons, back-to-back promotions), and
  3 have none at all, so their lift is either fragile or undefined.
* **Normal days disagree.** Even with ten comparable days, an ordinary Tuesday
  evening swings. A lift of 3x against a baseline that itself swings by half is
  not the same evidence as 3x against a steady one.

Without a flag, the only defence is a reader who has read ADR-005 and the
findings. Nana will not, and neither will the Module 5B pipeline that reads
these tables to decide what to watch live.

## What was built

Four columns on `marts.promo_performance`, added by migration **M005** to the
existing table (no rebuild; `kloudkart/migrations.py`) and recomputed on every
build by `marts.grade_promotions` (`kloudkart/marts.py`):

| column | meaning |
|---|---|
| `retail_net_lift_low`, `retail_net_lift_high` | 95 % range of the retail lift from the spread of the comparable days: baseline mean ± t·sd/√n (Student t, n = comparable days). `_high` is empty when the baseline could be zero. |
| `confidence` | `firm`: four or more comparable days, the range is above zero, at most a quarter of the revenue pending. `provisional`: the lift is clear but more than a quarter of the revenue is still pending. `weak`: fewer than four comparable days, or the range includes no effect. `not_measurable`: no comparable day. |
| `confidence_reasons` | every caveat that applies, in plain words, including those that do not lower the grade (Finance corrections in the window, the bulk buyer's share of revenue). |

All four are built-in Spark functions over the 74-row table; nothing touches
the events or order lines. Tested in `tests/test_marts.py`
(`test_grade_separates_firm_provisional_weak_and_unmeasurable`).

## What it shows on the real history

Migration M005 on the production tables (`make migrate`, 2026-12-12; result in
`lake.audit.schema_migrations`):

| grade | promotions | what it means for Nana |
|---|---:|---|
| firm | 54 | use the figure |
| provisional | 12 | the lift is clearly positive, but 62–79 % of the window's revenue is still pending: e.g. FS2603C (Fashion) reads +7,118 % today, range +6,148 % to +8,444 %, and will move as orders settle. Black Friday 2024 is one of them (71 % pending). |
| weak | 5 | FS2412A, FS2412B, FS2501A, FS2512A, FS2512B: the December peak and January lull leave only 1–3 comparable days. FS2512B's range is +615 % to +3,634 %: "large", but not a number to budget on. |
| not_measurable | 3 | FS2501B, FS2501C, FS2601A: early-January promotions with no comparable ordinary day; any lift quoted for them is invented. |

For the firm promotions the range is narrow (median high/low ratio 1.29), so
the headline figure can be used as it stands; the grade is what moves the
other 20 out of the ranking Nana would otherwise read top to bottom.

```sql
SELECT promo_code, promo_name, retail_net_lift, retail_net_lift_low,
       retail_net_lift_high, confidence, confidence_reasons
FROM lake.marts.promo_performance
ORDER BY confidence = 'firm' DESC, retail_net_lift DESC;
```

In a notebook, wrap it as `q(""" ... """)` without the final `;` (docs/querying.md).

## Why it is worth it

* **For Nana:** the memo can say "these N promotions are firm; these are
  provisional until the pending orders settle; these cannot be measured", and
  the table says the same thing row by row. A budget decision taken on a
  provisional figure is a known risk instead of a hidden one.
* **For Adwoa:** `WHERE confidence = 'firm'` is the honest default for any
  ranking; the reasons column answers "why is this one excluded?" without a
  trip to the engineer.
* **For Module 5B:** a machine-readable contract. The live pipeline can treat
  `provisional` promotions as "re-score after the next export" and ignore
  `not_measurable` ones when it learns what a normal hour looks like.
* **Cost:** under a second per build, four nullable columns, one migration.
  The grade's thresholds are constants at the top of `marts.py`, named and
  explained, so Finance can argue with them in one place.
