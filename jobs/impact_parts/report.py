# Builds the impact report dict from the promotion rows (variant summaries, funnel findings, ranking comparison).
from kloudkart.marts import BULK_MEDIAN_QTY  # bulk-buyer threshold quoted in the report

from .summary import summarise  # per-variant lift summaries


def build_report(rows: list[dict]) -> dict:  # assembles the report from the promotion rows
    """Returns the impact report dict from the promotion rows: variant effects, event findings and ranking overlap."""
    # Funnel: platform-era promotions where the old event name sees no views at all.
    no_views = [r["promo_code"] for r in rows if r["views"] and not r["views_old_name"]]  # promotions with views but none under the old name
    resent = [{"promo_code": r["promo_code"],  # promotions whose purchase events were re-sent
               "extra_purchase_events": r["purchase_events_resent"] - r["purchase_events"]}  # how many extra events
              for r in rows if r["purchase_events_resent"] != r["purchase_events"]]  # only where the counts differ

    # The analyst ranks promotions by revenue in the window; we rank by lift.
    by_rev = sorted(rows, key=lambda row: -(row["analyst"] or 0))  # analyst's ranking by window revenue
    by_lift = sorted([r for r in rows if r["retail_net_lift"] is not None],  # our ranking, promotions with a lift only
                     key=lambda row: -row["retail_net_lift"])  # by retail lift
    top_n = 10  # size of the top lists
    overlap = len({r["promo_code"] for r in by_rev[:top_n]}  # promotions in the analyst's top 10
                  & {r["promo_code"] for r in by_lift[:top_n]})  # that are also in ours

    return {  # the report
        "definition": "retail revenue lift = in-window retail net revenue / mean of the "  # what lift means, first half
                      "same clock window on comparable ordinary days - 1 (ADR-005)",  # second half
        "bulk_median_qty_threshold": BULK_MEDIAN_QTY,  # threshold that defines a bulk buyer
        "revenue_variants": summarise(rows),  # how each problem moves the lifts
        "events": {  # funnel findings
            "promos_with_views_but_zero_under_old_event_name": len(no_views),  # promotions invisible under the old name
            "of_promos": len(rows),  # out of this many
            "promos_with_resent_purchase_events": resent,  # promotions with re-sent purchases
        },  # end of the events block
        "analyst_ranking": {  # ranking comparison
            "top10_by_window_revenue": [r["promo_code"] for r in by_rev[:top_n]],  # analyst's top 10
            "top10_by_retail_lift": [r["promo_code"] for r in by_lift[:top_n]],  # our top 10
            "overlap": overlap,  # how many they share
        },  # end of the ranking block
    }  # end of the report
