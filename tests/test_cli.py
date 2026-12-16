# Command-line argument checks (plain Python, no Spark).

import argparse  # provides the error type raised for a bad argument

import pytest  # test framework: parametrize and raises helpers

from kloudkart import cli  # the module whose month argument parser is under test


@pytest.mark.parametrize("month", ["2024-10", "2025-11", "2026-09"])  # three months inside the history window
def test_month_inside_history_is_accepted(month):  # a valid month must come back unchanged
    """Proves months inside the exported history pass month_arg unchanged."""
    assert cli.month_arg(month) == month  # the parser returns the same text it was given


@pytest.mark.parametrize("month", ["2024-09", "2026-10", "1999-01", "2025-13", "2025-1", "nov-2025", ""])  # bad months
def test_month_outside_history_or_malformed_is_rejected(month):  # every bad value must be refused
    """Proves months outside the history, or badly formatted, make month_arg raise an error."""
    with pytest.raises(argparse.ArgumentTypeError):  # expects the parser to raise this error
        cli.month_arg(month)  # the call that must fail for each bad month
