# The tables package: Iceberg DDL for every table the pipeline owns, split into small parts; names re-exported.
from .ddl import ddl  # builds the list of CREATE statements
from .ensure import ensure_tables  # creates tables and their first snapshots
from .lists import CURATED_TABLES, MART_TABLES, PUBLISHED_TABLES  # table-name groups
from .props import (  # shared table properties and their SQL renderer
    COMMON_PROPS,
    _props,
)
