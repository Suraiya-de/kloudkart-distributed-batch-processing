# The Settings dataclass (paths and environment label) and the loader that reads env vars at call time.
# Env vars: KK_DATA_ROOT (raw data), KK_ENV (prod or a label such as dev), KK_EVIDENCE_DIR (run logs).
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

import os  # reads environment variables
from dataclasses import dataclass  # builds the immutable Settings record
from pathlib import Path  # typed filesystem paths

from .namespaces import NamespacesMixin  # namespace properties
from .sources import SourcesMixin  # source folder properties
from .tablenames import TableNamesMixin  # table name lookup


@dataclass(frozen=True)  # immutable so settings cannot drift during a run
class Settings(NamespacesMixin, TableNamesMixin, SourcesMixin):  # everything that differs between environments
    data_root: Path  # folder the generator wrote
    env: str  # "prod" or a label such as "dev"
    evidence_dir: Path  # where run logs and timing JSON go


def load_settings() -> Settings:  # builds Settings from env vars each time it is called
    """Reads KK_DATA_ROOT, KK_ENV and KK_EVIDENCE_DIR (with defaults) and returns a frozen Settings object."""
    return Settings(  # one immutable settings object
        data_root=Path(os.environ.get("KK_DATA_ROOT", "/home/jovyan/data/history")),  # raw data folder
        env=os.environ.get("KK_ENV", "prod"),  # environment label, prod by default
        evidence_dir=Path(os.environ.get("KK_EVIDENCE_DIR", "/home/jovyan/work/evidence")),  # evidence folder
    )  # end of the Settings call
