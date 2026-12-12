"""Project 74 multi-channel discovery connectors (Channels A, B, and C)."""
from connectors.base import (
    BaseCollector,
    CollectorOutcome,
    SUPPORTED_ATS_PLATFORMS,
    register_collector,
    get_collector,
)
from connectors import ats_collectors  # noqa: F401 - registers all 8 ATS + custom_html collectors

__all__ = [
    "BaseCollector",
    "CollectorOutcome",
    "SUPPORTED_ATS_PLATFORMS",
    "register_collector",
    "get_collector",
]
