"""Runtime configuration for the Kloud Kart history pipeline.

Everything that differs between environments (which generated copy to read,
which namespace to write) comes from environment variables, so the same code
runs against the 2 % development copy and the full history. Nothing secret is
read here: the only secret in the project (the Jupyter token) is never needed
by the jobs.

Environment variables
---------------------
KK_DATA_ROOT     folder the generator wrote (default /home/jovyan/data/history)
KK_ENV           "prod" (default) or any other label, e.g. "dev". Non-prod
                 environments write to namespaces prefixed with "<env>_" so a
                 development build can never overwrite what Adwoa queries.
KK_EVIDENCE_DIR  where run logs and timing JSON are written (default
                 /home/jovyan/work/evidence)
KK_LAKE_DIR      folder that holds the Iceberg warehouse; the writer lock and
                 the disk guard live here (default /home/jovyan/lake)
"""

from __future__ import annotations

import datetime as dt
import os
from dataclasses import dataclass
from pathlib import Path

CATALOG = "lake"

# Where the warehouse lives; read from the environment here, nothing is created.
LAKE_DIR = Path(os.environ.get("KK_LAKE_DIR", "/home/jovyan/lake"))

# The history the platform team exported. Used to bound "plausible" timestamps
# and to enumerate months for the single-month reprocess.
HISTORY_START = dt.date(2024, 10, 1)
HISTORY_END = dt.date(2026, 9, 30)

# A shopper session that started late on 30 Sep 2024 has views dated that
# evening; they are real (data_findings.md). Nothing earlier is plausible.
EARLIEST_PLAUSIBLE = HISTORY_START - dt.timedelta(days=1)

# Events are filed by the day (platform) or month (legacy) they ARRIVED, not the
# day they happened. The diagnosis measured ordinary lateness at up to 3 days
# and the February 2026 re-send at up to 7 (data_findings.md, F-07); 10 days
# gives a margin. A month is reprocessed by reading every arrival partition from
# its first day to this many days after its last day, then keeping only events
# that happened in the month. Every run re-measures the lateness and fails if
# it ever exceeds this margin (dq check arrival_lateness_within_window).
ARRIVAL_LATENESS_DAYS = 10

# The storefront moved platforms on this date (data_findings.md, F-01).
PLATFORM_LIVE = dt.date(2025, 7, 14)
# Cut-over weekend: the storefront was dark, no orders and no events. These days
# are real gaps, not lost data, and are excluded from every baseline.
DARK_DAYS = (dt.date(2025, 7, 12), dt.date(2025, 7, 13))

# Payment-gateway clock defect (data_findings.md, F-03): app orders placed from
# 2025-03-01 to 2026-04-30 (inclusive, local days) carry an order_ts one hour
# ahead of the moment the order was placed. Detected by joining every order to
# its own purchase events; corrected in the curated table, raw value kept.
GATEWAY_SKEW_FROM = dt.date(2025, 3, 1)
GATEWAY_SKEW_UNTIL = dt.date(2026, 4, 30)
GATEWAY_SKEW_SECONDS = 3600
GATEWAY_SKEW_CHANNEL = "app"

# Name of the Iceberg branch every write goes to before it is published.
STAGING_BRANCH = "staging"


@dataclass(frozen=True)
class Settings:
    data_root: Path
    env: str
    evidence_dir: Path

    # ---- namespaces ------------------------------------------------------
    def _ns(self, name: str) -> str:
        prefix = "" if self.env == "prod" else f"{self.env}_"
        return f"{CATALOG}.{prefix}{name}"

    @property
    def curated_ns(self) -> str:
        return self._ns("curated")

    @property
    def marts_ns(self) -> str:
        return self._ns("marts")

    @property
    def audit_ns(self) -> str:
        return self._ns("audit")

    # ---- tables ----------------------------------------------------------
    def table(self, name: str) -> str:
        """Fully qualified name of a pipeline table, e.g. table('events')."""
        ns = {
            "events": self.curated_ns,
            "order_lines": self.curated_ns,
            "products": self.curated_ns,
            "promotions": self.curated_ns,
            "finance_corrections": self.curated_ns,
            "quarantine": self.curated_ns,
            "hourly_activity": self.marts_ns,
            "daily_category_activity": self.marts_ns,
            "promo_performance": self.marts_ns,
            "promo_baseline_days": self.marts_ns,
            "source_files": self.audit_ns,
            "reconciliation": self.audit_ns,
            "runs": self.audit_ns,
            "dq_results": self.audit_ns,
        }[name]
        return f"{ns}.{name}"

    # ---- source folders --------------------------------------------------
    @property
    def clickstream_dir(self) -> Path:
        return self.data_root / "clickstream"

    @property
    def orders_dir(self) -> Path:
        return self.data_root / "orders"

    @property
    def products_file(self) -> Path:
        return self.data_root / "reference" / "products.parquet"

    @property
    def promotions_file(self) -> Path:
        return self.data_root / "reference" / "promotions.csv"

    @property
    def corrections_file(self) -> Path:
        return self.data_root / "corrections" / "finance_corrections.csv"

    @property
    def lock_file(self) -> Path:
        # One writer at a time: the file-system Iceberg catalog is not safe for
        # concurrent commits. Kept beside the warehouse, not in the raw data.
        return LAKE_DIR / f"kk-pipeline-{self.env}.lock"


def load_settings() -> Settings:
    return Settings(
        data_root=Path(os.environ.get("KK_DATA_ROOT", "/home/jovyan/data/history")),
        env=os.environ.get("KK_ENV", "prod"),
        evidence_dir=Path(os.environ.get("KK_EVIDENCE_DIR", "/home/jovyan/work/evidence")),
    )
