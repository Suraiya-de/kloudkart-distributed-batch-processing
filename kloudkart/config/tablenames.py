# Settings mixin that maps a short table name to its fully qualified Iceberg name.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)


class TableNamesMixin:  # adds table() to Settings; relies on the namespace properties
    # ---- tables ----------------------------------------------------------
    # Fully qualified name of a pipeline table, e.g. table('events').
    def table(self, name: str) -> str:  # looks up which namespace holds the table
        """Returns the fully qualified Iceberg name of a pipeline table; an unknown short name raises KeyError."""
        ns = {  # table name -> namespace it lives in
            "events": self.curated_ns,  # curated clickstream events
            "order_lines": self.curated_ns,  # curated order lines
            "products": self.curated_ns,  # product catalogue
            "promotions": self.curated_ns,  # promotion calendar
            "finance_corrections": self.curated_ns,  # Finance's correction list with outcomes
            "quarantine": self.curated_ns,  # rejected rows with reasons
            "hourly_activity": self.marts_ns,  # hourly mart
            "daily_category_activity": self.marts_ns,  # daily per-category mart
            "promo_performance": self.marts_ns,  # promotion lift mart
            "promo_baseline_days": self.marts_ns,  # baseline days used for promotion lift
            "source_files": self.audit_ns,  # ledger of raw files read
            "reconciliation": self.audit_ns,  # row accounting per source and month
            "runs": self.audit_ns,  # one row per pipeline run
            "dq_results": self.audit_ns,  # data-quality check results
        }[name]  # unknown names raise KeyError
        return f"{ns}.{name}"  # namespace plus table name
