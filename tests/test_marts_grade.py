# Mart test: promotion grading separates firm, provisional, weak and unmeasurable results.

from helpers_marts import _perf  # builds a promotion-performance frame

from kloudkart import marts  # the mart functions under test


def test_grade_separates_firm_provisional_weak_and_unmeasurable(spark):  # one case per confidence grade
    """Proves promotion grading gives firm, provisional, weak or not_measurable, with right reasons and lift ranges."""
    perf = _perf(spark, [  # promotion rows
        # code       days  in-window  base   sd    pending corrected
        ("FIRM",     8,    "1000.00", 100.0, 10.0, 0.05,   0),  # clear lift, little pending
        ("PENDING",  8,    "1000.00", 100.0, 10.0, 0.60,   0),  # most revenue still pending
        ("THIN",     2,    "1000.00", 100.0, 10.0, 0.05,   0),  # only two baseline days
        ("NOISY",    8,    "130.00",  100.0, 60.0, 0.05,   0),  # baseline too noisy for the lift
        ("NONE",     0,    "1000.00", None,  None, 0.05,   0),  # no baseline at all
        ("CORR",     8,    "1000.00", 100.0, 10.0, 0.05,   3),  # three corrected lines
    ])  # end of the rows
    out = {r["promo_code"]: r for r in marts.grade_promotions(perf).collect()}  # grades and indexes by promo code

    assert out["FIRM"]["confidence"] == "firm"  # the clear case is firm
    assert out["FIRM"]["confidence_reasons"] == []  # with nothing to caveat
    # 95 % range around lift 9.0: baseline 100 +- 2.365 * 10 / sqrt(8)
    m = 2.365 * 10 / 8 ** 0.5  # half-width of the baseline range
    assert abs(out["FIRM"]["retail_net_lift_low"] - (1000 / (100 + m) - 1)) < 1e-9  # the low end of the lift range
    assert abs(out["FIRM"]["retail_net_lift_high"] - (1000 / (100 - m) - 1)) < 1e-9  # the high end of the lift range

    assert out["PENDING"]["confidence"] == "provisional"  # pending revenue makes it provisional
    assert "60 % of the window's revenue is still pending" in out["PENDING"]["confidence_reasons"][0]  # and says why
    assert out["THIN"]["confidence"] == "weak"  # too few baseline days is weak
    assert out["THIN"]["confidence_reasons"][0] == "only 2 comparable ordinary day(s)"  # and says why
    # in-window 130 against a baseline that swings by +-60: the range includes no effect
    assert out["NOISY"]["confidence"] == "weak"  # a noisy baseline is weak
    assert out["NOISY"]["retail_net_lift_low"] < 0  # the lift range reaches below zero
    assert out["NONE"]["confidence"] == "not_measurable"  # no baseline means not measurable
    assert out["NONE"]["retail_net_lift_low"] is None  # so there is no lift range
    # a caveat that does not lower the grade is still stated
    assert out["CORR"]["confidence"] == "firm"  # corrections do not lower the grade
    assert out["CORR"]["confidence_reasons"] == ["3 line(s) carry Finance's corrected discount"]  # but they are stated
