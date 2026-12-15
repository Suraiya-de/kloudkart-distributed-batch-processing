# Settings mixin that locates the raw source folders, reference files and the writer lock.
from __future__ import annotations  # lets annotations be written as plain text on older syntax

from pathlib import Path  # typed filesystem paths

from .history import LAKE_DIR  # warehouse folder, where the lock file lives


class SourcesMixin:  # adds source-path properties to Settings; relies on self.data_root and self.env
    # ---- source folders --------------------------------------------------
    @property  # exposed as an attribute, not a call
    def clickstream_dir(self) -> Path:  # folder of raw clickstream exports
        return self.data_root / "clickstream"  # <data_root>/clickstream

    @property  # exposed as an attribute, not a call
    def orders_dir(self) -> Path:  # folder of raw order exports
        return self.data_root / "orders"  # <data_root>/orders

    @property  # exposed as an attribute, not a call
    def products_file(self) -> Path:  # product catalogue file
        return self.data_root / "reference" / "products.parquet"  # reference Parquet

    @property  # exposed as an attribute, not a call
    def promotions_file(self) -> Path:  # promotion calendar file
        return self.data_root / "reference" / "promotions.csv"  # reference CSV

    @property  # exposed as an attribute, not a call
    def corrections_file(self) -> Path:  # Finance's corrections list
        return self.data_root / "corrections" / "finance_corrections.csv"  # corrections CSV

    @property  # exposed as an attribute, not a call
    def lock_file(self) -> Path:  # lock that allows one writer at a time
        # One writer at a time: the file-system Iceberg catalog is not safe for
        # concurrent commits. Kept beside the warehouse, not in the raw data.
        return LAKE_DIR / f"kk-pipeline-{self.env}.lock"  # one lock per environment label
