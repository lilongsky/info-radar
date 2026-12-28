"""Magpie ZDR cloud gateway client, record/replay fixtures, and cognitive port adapter."""

from inforadar.adapters.magpie.client import (
    LocalScopeCloudLeakError,
    MagpieBudgetError,
    MagpieClient,
    MagpieQuarantinedError,
    MagpieTruncationError,
    assert_cloud_allowed,
    build_outbound_ssl_context,
)
from inforadar.adapters.magpie.reader_adapter import MagpieReaderAdapter
from inforadar.adapters.magpie.recorder import (
    MagpieRecorder,
    RecorderMissError,
    compute_request_key,
)

__all__ = [
    "LocalScopeCloudLeakError",
    "MagpieBudgetError",
    "MagpieClient",
    "MagpieQuarantinedError",
    "MagpieReaderAdapter",
    "MagpieRecorder",
    "MagpieTruncationError",
    "RecorderMissError",
    "assert_cloud_allowed",
    "build_outbound_ssl_context",
    "compute_request_key",
]
