# Runtime configuration package: re-exports every setting, constant and the Settings loader.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from .history import (  # history window
    ARRIVAL_LATENESS_DAYS,
    CATALOG,
    EARLIEST_PLAUSIBLE,
    HISTORY_END,
    HISTORY_START,
    LAKE_DIR,
)
from .incidents import (  # incident dates and the staging branch name
    DARK_DAYS,  # days the storefront was dark
    GATEWAY_SKEW_CHANNEL,  # channel carrying the clock skew
    GATEWAY_SKEW_FROM,  # first skewed day
    GATEWAY_SKEW_SECONDS,  # size of the skew
    GATEWAY_SKEW_UNTIL,  # last skewed day
    PLATFORM_LIVE,  # platform cut-over date
    STAGING_BRANCH,  # Iceberg staging branch name
)  # end of the incidents import
from .settings import Settings, load_settings  # settings record and its loader
