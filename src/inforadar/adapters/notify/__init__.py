"""Notification delivery adapters: outbox dispatcher, ShadowSink, and MainDeliveryAdapter."""

from inforadar.adapters.notify.main_delivery import MainDeliveryAdapter
from inforadar.adapters.notify.outbox_dispatcher import DispatchSummary, OutboxDispatcher
from inforadar.adapters.notify.shadow_sink import ShadowBlockedExternalError, ShadowSink

__all__ = [
    "DispatchSummary",
    "MainDeliveryAdapter",
    "OutboxDispatcher",
    "ShadowBlockedExternalError",
    "ShadowSink",
]
