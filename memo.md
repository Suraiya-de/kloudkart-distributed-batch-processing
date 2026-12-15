**To:** Nana Adjei
**From:** Data engineering
**Date:** 15 December 2026
**Re:** What two years of promotions actually did, and whether we need a cluster

**In short:** every promotion we can measure raised sales while it ran, usually
by a lot, and deeper discounts did not buy bigger jumps. You do not need to pay
for a cluster today. Finance's corrections barely move the promotion figures;
other problems in the raw data moved them much more, and are fixed. 19 of the
74 promotions carry a caveat, and the table says which ones and why.

**What the promotions did** (October 2024 to September 2026; ordinary shoppers
only, see below)

- All 74 promotions can be compared with ordinary days (same weekday, same
  hours, same season, within five weeks), and all 74 sold more. A typical flash
  sale took about 17 times an ordinary day's revenue for those hours; the
  weakest 2.6 times, the strongest 150. Appliances respond most (about 31
  times), then Groceries (18) and Fashion (12); Phones least (7).
- Black Friday covers the whole site for a day: a smaller multiple (2.6 times
  in 2025) but GHS 8.1 million above an ordinary Friday.
- **Bigger discounts did not produce bigger jumps.** Sales at 10 % off rose as
  much as sales at 40 % off, or more (typically 28 times against 14). Part of
  that is which categories got which discounts, but there is no sign that
  deeper cuts pay for themselves.
- Promotions brought in about GHS 271 million more than ordinary days would
  have; the discounts given in those windows cost about GHS 105 million, and
  some went to shoppers who would have bought anyway. Part of the gain is
  borrowed: in the 24 hours after a promotion, sales run about 11 % below
  ordinary (49 of 74 promotions).
- One reseller account buys in bulk at random times. Its orders are real
  revenue but not a response to promotions, and counting them would distort 71
  of the 74 figures, so the headline figures leave it out.

**Do you need a cluster?** No, not now. The whole two-year history rebuilds on
one ordinary machine in 18 minutes, against a target of 20. One month re-runs
in about 3 minutes 20 seconds without touching the others, slightly over the
3-minute target. Two simpler approaches were tried on the same machine; both
ran out of memory. At three times today's volume (measured on a scaled copy) the
same machine would need roughly 40 to 50 minutes for a full rebuild and about
6 minutes for a month, missing both targets. Even then the first step is one
larger machine with about four times the processors, not a cluster. We should
re-test when volume doubles, before buying anything.

**What Finance's corrections changed:** 1,884 of the 1,891 corrections were
applied, each recording why and when it was raised, and the before-and-after
versions are kept for auditors. Two were exact repeats. Five refer to orders
that appear in no export, and Finance needs to look at those. Only one
promotion moved by more than 5 points: the March 2026 flash sale (FS2603A),
from +2,298 % to +2,052 %. The bigger corrections were ours: a one-hour clock
error on app orders (1.27 million lines) shifted 47 promotions' figures;
November 2025, exported twice, would have distorted 9; and the old report
included the reseller, so its top 10 shares only 7 promotions with the
corrected top 10.

**What we could not verify**

- **12 promotions are provisional:** more than a quarter of their revenue is
  still in orders not yet delivered, cancelled or returned, so their figures
  will move. Black Friday 2024 is one of them.
- **7 promotions are weak** (December and early January): only one to three
  comparable ordinary days exist, so "ordinary" is uncertain. Every promotion
  has at least one, so none is unmeasurable.
- Returns after the last export date are not in the data, and the five
  unknown-order corrections stay open until Finance identifies them.

Each promotion's figure now comes with a likely range and a grade (firm,
provisional, weak, cannot be measured) giving the reason. 55 promotions are
firm; those are the ones to plan the next season on.
