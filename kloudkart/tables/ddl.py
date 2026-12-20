# ddl(s): the ordered list of CREATE/ALTER statements for every Iceberg table the pipeline owns.
from __future__ import annotations  # annotations are not evaluated at import time

from ..config import (
    Settings,  # the settings object that knows the namespaces and table names
)
from .ddl_audit_a import reconciliation_sql, source_files_sql  # audit tables, part a
from .ddl_audit_b import dq_results_sql, runs_sql  # audit tables, part b
from .ddl_events import events_sql  # the events table
from .ddl_finance import finance_corrections_sql  # corrections table
from .ddl_hourly import hourly_activity_sql  # the hourly activity mart
from .ddl_order_lines import order_lines_sql  # the order_lines table
from .ddl_promo import promo_performance_sql  # the promo_performance mart
from .ddl_promo_baseline import promo_baseline_days_sql  # the baseline days table
from .ddl_quarantine import quarantine_sql  # quarantine table
from .ddl_reference import (  # products and promotions tables
    products_sql,
    promotions_sql,
)


def ddl(s: Settings) -> list[str]:  # CREATE statements, idempotent (IF NOT EXISTS)
    """Returns the ordered list of idempotent CREATE and ALTER statements for every table the pipeline owns."""
    return [  # the statements, in the order they must run
        f"CREATE NAMESPACE IF NOT EXISTS {s.curated_ns}",  # namespace for the curated tables
        f"CREATE NAMESPACE IF NOT EXISTS {s.marts_ns}",  # namespace for the marts
        f"CREATE NAMESPACE IF NOT EXISTS {s.audit_ns}",  # namespace for the audit tables
        # ------------------------------------------------------- curated
        events_sql(s), order_lines_sql(s),  # the two big curated tables
        (f"ALTER TABLE {s.table('order_lines')} WRITE DISTRIBUTED BY PARTITION "  # first half of the write-order statement
        "LOCALLY ORDERED BY order_date, category"),  # second half: sort inside each partition
        products_sql(s), promotions_sql(s),  # reference tables
        finance_corrections_sql(s), quarantine_sql(s),  # corrections and rejected rows
        # -------------------------------------------------------- marts
        hourly_activity_sql(s), promo_performance_sql(s),  # the two marts
        promo_baseline_days_sql(s),  # which ordinary days each promotion was compared with
        # -------------------------------------------------------- audit
        source_files_sql(s), reconciliation_sql(s),  # raw-file list and row accounting
        dq_results_sql(s), runs_sql(s),  # data-quality results and run log
    ]  # end of the statement list
