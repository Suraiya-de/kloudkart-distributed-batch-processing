# Tiny helper: a safe ratio that treats an empty denominator as perfect (1.0).
from __future__ import annotations  # lets annotations be written as plain text on older syntax


def _ratio(num, den) -> float:  # numerator over denominator
    return float(num or 0) / float(den) if den else 1.0  # NULL numerator counts as 0; no denominator gives 1.0
