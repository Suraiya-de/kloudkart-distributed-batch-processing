# The three exception types a run can raise: lock held, data-quality gate failed, disk too full.


class PipelineLocked(RuntimeError):  # another run already holds the single-writer lock
    pass  # no extra behaviour: the type itself is the signal


class DataQualityFailure(RuntimeError):  # a reconciliation or data-quality check failed, so nothing is published
    pass  # no extra behaviour: the type itself is the signal


class DiskSpaceGuard(RuntimeError):  # free disk fell below a safe floor
    pass  # no extra behaviour: the type itself is the signal
