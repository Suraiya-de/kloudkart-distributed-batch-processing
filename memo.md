**To:** Nana Adjei
**From:** Data engineering
**Date:** 15 December 2026
**Re:** What two years of promotions actually did, and whether we need a cluster

**In short:** every promotion we can measure raised sales while it ran, usually
by a lot, and deeper discounts did not buy bigger jumps. You do not need to pay
for a cluster today. Finance's corrections barely move the figures; other
problems in the raw data moved them much more, and are fixed. 19 of the 74
promotions carry a caveat, and the table says which ones and why.

**What the promotions did** (October 2024 to September 2026; ordinary shoppers
only)

- All 74 promotions sold more than comparable ordinary days (same weekday and
  hours, same season, within five weeks). A typical flash sale took about 17
  times an ordinary day's revenue for those hours; the weakest 2.6 times, the
  strongest 150. Appliances respond most (about 31 times), Phones least (7).
- Black Friday 2025 was a smaller multiple (2.6 times) but GHS 8.1 million above
  an ordinary Friday.
- **Bigger discounts did not produce bigger jumps.** Sales at 10 % off rose as
  much as sales at 40 % off, or more (typically 28 times against 14). Part of
  that is which categories got which discounts, but deeper cuts show no sign of
  paying for themselves.
- Promotions brought in about GHS 271 million more than ordinary days would
  have; the discounts cost about GHS 105 million. Part of the gain is borrowed:
  for 24 hours after a promotion, sales run about 11 % below ordinary (49 of
  74 promotions).
- One reseller account buys in bulk at random times. Counting it would distort
  71 of the 74 figures, so the headline figures leave it out.

**Do you need a cluster?** No, not now. The whole two-year history usually
rebuilds on one ordinary machine in 18 to 19 minutes (one unattended night took
21), against a target of 20. One month re-runs in about 3 minutes 20 seconds
without touching the others, slightly over the 3-minute target. Two simpler approaches both ran out of memory. At
three times today's volume this machine would need roughly 40 to 50 minutes
for a full rebuild and 6 for a month; even then the first step is one larger
machine, not a cluster. We should re-test when volume doubles.

**What Finance's corrections changed:** 1,884 of the 1,891 corrections were
applied, with before-and-after versions kept for auditors. Two were exact
repeats; five refer to orders that appear in no export, and Finance needs to
look at those. Only one promotion moved by more than 5 points: the March 2026
flash sale, from +2,298 % to +2,052 %. The bigger corrections were ours: a
one-hour clock error on app orders (1.27 million lines) shifted 47 promotions;
November 2025, exported twice, would have distorted 9; and the old report
included the reseller, so its top 10 shared only 7 promotions with the
corrected top 10.

**What we could not verify**

- **12 promotions are provisional:** over a quarter of their revenue is in
  orders not yet delivered, cancelled or returned, so their figures will move.
  Black Friday 2024 is one of them.
- **7 promotions are weak** (December and early January): only one to three
  comparable ordinary days exist, so "ordinary" is uncertain.
- Returns after the last export date are not in the data.

Each figure now comes with a likely range and a grade with the reason. 55
promotions are firm; plan the next season on those.
