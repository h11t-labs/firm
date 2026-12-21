"""Optional S3 infrastructure shared by firm adapters."""

import os
import warnings

_warned_pid: int | None = None


def warn_alpha() -> None:
    """Warn on first primary S3 use, including in a forked worker."""
    global _warned_pid
    pid = os.getpid()
    if _warned_pid == pid:
        return
    warnings.warn(
        "Firm S3 backends are in alpha and are not recommended for critical production "
        "workloads. APIs and object layouts may change. Test recovery and load before deployment.",
        RuntimeWarning,
        stacklevel=2,
    )
    _warned_pid = pid
