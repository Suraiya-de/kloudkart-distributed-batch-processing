# Constants of the marts: the all-categories label, baseline and bulk-buyer rules, trust thresholds and the Student t table.
CATEGORIES_ALL = "ALL"  # category label of the whole-site row in the hourly and daily marts
BASELINE_WEEKS = 5  # a comparable ordinary day lies within this many weeks either side of the promotion
BULK_MEDIAN_QTY = 10  # a customer whose median line quantity is at least this is a bulk buyer

# How far a promotion's figures can be trusted (grade_promotions, ADR-005).
MIN_FIRM_BASELINE_DAYS = 4      # fewer comparable days: the "normal" is a guess
MAX_FIRM_PENDING_SHARE = 0.25   # more revenue still pending: the figure will move
# Two-sided 95 % Student t for n-1 degrees of freedom (n = baseline days, 2..10).
T95 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365,  # t values for 1 to 7 degrees of freedom
       8: 2.306, 9: 2.262}  # t values for 8 and 9 degrees of freedom
