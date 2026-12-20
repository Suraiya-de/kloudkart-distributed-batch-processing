# The ordered list of migrations; a fresh environment applies all of them after the v1 tables from kloudkart/tables/.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from .m001 import m001_daily_category_activity  # M001 function
from .m002 import m002_correction_reason  # M002 function
from .m003 import m003_hash_distribution  # M003 function
from .m004 import m004_fill_daily_from_hourly  # M004 function
from .m005 import m005_promotion_confidence  # M005 function
from .record import Migration  # migration record type

MIGRATIONS = [  # applied in this order, each once
    Migration("M001", "Adwoa: daily_category_activity mart (last 90 days by day and category)",  # id and description
              m001_daily_category_activity),  # function
    Migration("M002", "Finance: every corrected line records why", m002_correction_reason),  # id, description, function
    Migration("M003", "Write distribution hash-by-partition (was range); no sort for events",  # id and description
              m003_hash_distribution),  # function
    Migration("M004", "Fill daily_category_activity for all history from hourly_activity",  # id and description
              m004_fill_daily_from_hourly),  # function
    Migration("M005", "promo_performance: 95 % lift range and a trust grade with reasons",  # id and description
              m005_promotion_confidence),  # function
]  # end of the registry
