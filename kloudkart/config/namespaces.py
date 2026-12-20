# Settings mixin that derives the Iceberg namespaces (curated, marts, audit) from the environment label.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from .history import CATALOG  # catalog name that prefixes every namespace


class NamespacesMixin:  # adds namespace properties to Settings; relies on self.env
    # ---- namespaces ------------------------------------------------------
    def _ns(self, name: str) -> str:  # builds "<catalog>.<env prefix><name>"
        """Builds a full namespace name from the catalog, an environment prefix (none for prod) and a short name."""
        prefix = "" if self.env == "prod" else f"{self.env}_"  # non-prod environments get an "<env>_" prefix
        return f"{CATALOG}.{prefix}{name}"  # fully qualified namespace

    @property  # exposed as an attribute, not a call
    def curated_ns(self) -> str:  # namespace of the curated tables
        """Returns the namespace that holds the curated tables for the current environment."""
        return self._ns("curated")  # e.g. lake.curated

    @property  # exposed as an attribute, not a call
    def marts_ns(self) -> str:  # namespace of the published marts
        """Returns the namespace that holds the published mart tables for the current environment."""
        return self._ns("marts")  # e.g. lake.marts

    @property  # exposed as an attribute, not a call
    def audit_ns(self) -> str:  # namespace of the audit tables
        """Returns the namespace that holds the audit tables for the current environment."""
        return self._ns("audit")  # e.g. lake.audit
