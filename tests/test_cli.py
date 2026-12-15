"""Command-line argument checks (plain Python, no Spark)."""

import argparse

import pytest

from kloudkart import cli


@pytest.mark.parametrize("month", ["2024-10", "2025-11", "2026-09"])
def test_month_inside_history_is_accepted(month):
    assert cli.month_arg(month) == month


@pytest.mark.parametrize("month", ["2024-09", "2026-10", "1999-01", "2025-13", "2025-1", "nov-2025", ""])
def test_month_outside_history_or_malformed_is_rejected(month):
    with pytest.raises(argparse.ArgumentTypeError):
        cli.month_arg(month)
