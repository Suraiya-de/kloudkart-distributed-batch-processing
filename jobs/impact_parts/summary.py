# Summarises, per variant, how far the lift moves from the correct one across promotions.
from .variants import (  # variant names and the materiality threshold
    MATERIAL_PP,
    REVENUE_VARIANTS,
)


def summarise(rows: list[dict]) -> dict:  # one summary dict per non-correct revenue variant
    """Returns, per wrong revenue variant, how far each promotion's lift moves from the correct lift."""
    out = {}  # variant -> summary
    with_base = [r for r in rows if r.get("base_correct")]  # promotions that have a baseline
    for v in REVENUE_VARIANTS[1:]:  # every variant except "correct"
        deltas, flips, material = [], [], []  # lift changes, sign changes, material changes
        for r in with_base:  # each promotion
            lc = r["correct"] / r["base_correct"] - 1  # lift under the correct definition
            lv = (r[v] / r["base_" + v] - 1) if r.get("base_" + v) else None  # lift under this variant, if it has a baseline
            if lv is None:  # variant has no baseline for this promotion
                continue  # nothing to compare
            d = lv - lc  # how far the variant moves the lift
            deltas.append((abs(d), r["promo_code"], round(lc, 4), round(lv, 4)))  # keeps size, promotion and both lifts
            if abs(d) >= MATERIAL_PP:  # moves at least 5 percentage points
                material.append(r["promo_code"])  # counts as material
            if (lc > 0) != (lv > 0):  # the story flips from gain to loss or back
                flips.append(r["promo_code"])  # counts as a sign change
        deltas.sort(reverse=True)  # largest change first
        rev_c = sum(r["correct"] for r in rows)  # in-window revenue, correct definition
        rev_v = sum(r[v] for r in rows)  # in-window revenue, this variant
        out[v] = {  # the summary for this variant
            "promos_with_baseline": len(with_base),  # promotions that could be compared
            "promos_lift_moves_5pp_or_more": len(material),  # how many moved materially
            "promos_whose_lift_changes_sign": flips,  # which flipped sign
            "mean_abs_lift_change_pp": round(100 * sum(d[0] for d in deltas) / len(deltas), 2)  # average absolute change in points
            if deltas else None,  # None when nothing could be compared
            "largest_changes": [  # the five biggest movers
                {"promo_code": c, "correct_lift": lc, "variant_lift": lv}  # promotion with both lifts
                for _, c, lc, lv in deltas[:5]],  # taken from the sorted list
            "in_window_revenue_ghs": {"correct": round(rev_c, 2), "variant": round(rev_v, 2),  # revenue under each definition
                                      "change": round(rev_v - rev_c, 2)},  # and the difference
        }  # end of this variant's summary
    return out  # all variant summaries
