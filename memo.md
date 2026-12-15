**To:** Nana Adjei
**From:** Data engineering
**Date:** 14 December 2026
**Re:** What two years of promotions actually did, and whether we need a cluster

**In short:** every promotion we can measure raised sales while it ran,
usually by a lot. Deeper discounts did not buy bigger jumps. You do not need
to pay for a cluster today. Finance's corrections barely move the promotion
figures; other problems in the raw data moved them much more, and are fixed.
19 of the 74 promotions carry a caveat, and the table says which ones and why.

**What the promotions did** (October 2024 to September 2026; ordinary shoppers
only, see below)

- All 74 promotions can be compared with ordinary days: the same weekday, the
  same hours, the same season, within five weeks. All 74 sold more than
  ordinary days do. A typical flash sale took about 17 times an ordinary
  day's revenue for those hours. The weakest was 2.6 times, the strongest 150.
- Appliances respond most (a typical flash sale about 31 times ordinary), then
  Groceries (about 18 times) and Fashion (about 12 times). Phones respond
  least (about 7 times).
- Black Friday is a different animal. It covers the whole site for a whole day,
  so the multiple is smaller (2.6 times in 2025) but the money is large:
  GHS 8.1 million above an ordinary Friday in 2025.
- **Bigger discounts did not produce bigger jumps.** Sales at 10 % off rose as
  much as sales at 40 % off, or more (typical: 28 times vs 14 times). Part of
  this is which categories got which discounts, but there is no sign that
  deeper cuts pay for themselves.
- Across the 74, promotions brought in about GHS 271 million more than ordinary
  days would have, while the discounts given in those windows cost about
  GHS 105 million. Some of that discount went to shoppers who would have bought
  anyway.
- Some of the gain is borrowed from the next day: in the 24 hours after a
  promotion, sales are typically 11 % below ordinary (49 of 74 promotions). That
  is small next to the jump itself.
- One reseller account buys in bulk (10 or more of an item per line) at random
  times. Its orders are real revenue, but they are not a response to
  promotions. Counting them would distort 71 of the 74 figures, so the
  headline figures leave that account out.

**Do you need a cluster?** No, not now. The whole two-year history rebuilds on
one ordinary machine in 18 minutes, against a target of 20. One month
re-runs in 3 to 3.5 minutes (best 185 s, median 201 s) without touching the others,
just over the 3-minute target. Two cheaper approaches
were tried on the same machine. Both ran out of memory and did not finish.
The approach we use spreads the work into small pieces and does not have that
problem. **At three times today's volume** (measured on a scaled copy of the
data) the same machine would need roughly 45–55 minutes for a full rebuild and
about 5 minutes for a month, missing both targets. Even then, the first step is
one larger machine with about four times the processors, not a cluster: the
work runs unchanged on it. We should re-test when volume doubles, before
buying anything.

**What Finance's corrections changed:** 1,884 of the 1,891 corrections were
applied, each line recording why and when it was raised. Before-and-after
versions are kept, so an auditor can see both. Two rows were exact repeats.
Five refer to orders that appear in no export, and Finance needs to look at
those. Only one promotion moved by more than 5 points: the March 2026 flash
sale (FS2603A), from +2,298 % to +2,052 %. The bigger corrections were ours:

- A one-hour clock error on app orders (1.27 million lines) was moving sales
  into the wrong hour. It shifted 47 promotions' figures.
- November 2025 was exported twice. Counting it twice would distort 9
  promotions.
- The old report also included the reseller. Its top-10 ranking shares only
  7 promotions with the corrected top 10.

**What we could not verify**

- **12 promotions are provisional.** More than a quarter of their revenue is
  still in orders not yet delivered, cancelled or returned, so their figures
  will move. Black Friday 2024 is one of them.
- **7 promotions are weak** (December and early January): there were
  only one to three comparable ordinary days, so "ordinary" is uncertain.
  Every promotion has at least one comparable day, so none is unmeasurable.
- Returns made after the last export date are not in the data.
- The five corrections for unknown orders, until Finance identifies them.

Each promotion's figure now comes with a likely range and a grade (firm,
provisional, weak, cannot be measured) stating the reason. 55 promotions are
firm; those are the ones to plan the next season on.
