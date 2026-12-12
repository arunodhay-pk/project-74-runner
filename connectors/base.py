"""Extensible collector base interface and registry for all ATS & custom career portals."""
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional

SUPPORTED_ATS_PLATFORMS = (
    "workday",
    "greenhouse",
    "lever",
    "oracle_cloud",
    "smartrecruiters",
    "successfactors",
    "phenom",
    "icims",
    "custom_html",
)


@dataclass
class CollectorOutcome:
    jobs: List[Dict[str, Any]] = field(default_factory=list)
    incomplete: bool = False
    errors: List[str] = field(default_factory=list)
    source_channel: str = "channel_b_direct"

    def as_tuple(self):
        return self.jobs, self.incomplete, self.errors


class BaseCollector(ABC):
    platform: str = "base"

    @abstractmethod
    def collect(
        self,
        emp: Dict[str, Any],
        session: Any = None,
        title_filter: Optional[Callable[[str], bool]] = None,
        seen_keys: Optional[set] = None,
    ) -> CollectorOutcome:
        """Fetch raw normalized-ready job dicts for one employer."""
        raise NotImplementedError


_REGISTRY: Dict[str, BaseCollector] = {}


def register_collector(platform: str, collector: BaseCollector) -> None:
    _REGISTRY[platform.strip().lower()] = collector


def get_collector(platform: str) -> Optional[BaseCollector]:
    if not platform:
        return None
    p = platform.strip().lower()
    if p == "oracle_rc":
        p = "oracle_cloud"
    return _REGISTRY.get(p)
