"""Configuration dataclass with safe defaults and bounds clamping."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any


def _as_int(value: Any, default: int, *, minimum: int, maximum: int) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    return max(minimum, min(maximum, parsed))


def _as_float(value: Any, default: float, *, minimum: float, maximum: float) -> float:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return default
    return max(minimum, min(maximum, parsed))


def _as_bool(value: Any, default: bool) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in {"true", "1", "yes", "on"}:
            return True
        if lowered in {"false", "0", "no", "off"}:
            return False
    return default


def _as_group_list(value: Any) -> list[str]:
    if not isinstance(value, (list, tuple, set)):
        return []
    result: list[str] = []
    for item in value:
        text = str(item).strip()
        if text:
            result.append(text)
    return result


@dataclass(slots=True)
class PluginConfig:
    """Runtime plugin configuration parsed from AstrBotConfig."""

    group_filter_mode: str = "whitelist"
    enabled_groups: list[str] = field(default_factory=list)
    page_size: int = 200
    tick_max_pages: int = 20
    tick_max_seconds: float = 8.0
    server_call_delay: float = 0.25
    retention_days: int = 90
    query_default_days: int = 7
    result_limit: int = 50
    query_wait_seconds: float = 3.0
    on_query_sync: bool = True
    live_capture: bool = True
    store_raw_json: bool = False
    timezone: str = "Asia/Shanghai"
    max_concurrent_groups: int = 2

    def __post_init__(self) -> None:
        mode = str(self.group_filter_mode or "whitelist").strip().lower()
        self.group_filter_mode = mode if mode in {"whitelist", "blacklist"} else "whitelist"
        # Inclusive-anchor OneBot pagination requires page_size >= 2 to advance backward.
        self.page_size = max(2, min(200, int(self.page_size)))

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any] | None) -> PluginConfig:
        """Create a validated PluginConfig from a mapping (e.g. AstrBotConfig)."""
        if not isinstance(raw, Mapping):
            return cls()

        tz = str(raw.get("timezone") or "Asia/Shanghai").strip() or "Asia/Shanghai"
        mode = str(raw.get("group_filter_mode") or "whitelist").strip().lower()
        if mode not in {"whitelist", "blacklist"}:
            mode = "whitelist"
        return cls(
            group_filter_mode=mode,
            enabled_groups=_as_group_list(raw.get("enabled_groups")),
            page_size=_as_int(raw.get("page_size"), 200, minimum=2, maximum=200),
            tick_max_pages=_as_int(raw.get("tick_max_pages"), 20, minimum=1, maximum=200),
            tick_max_seconds=_as_float(raw.get("tick_max_seconds"), 8.0, minimum=0.5, maximum=60.0),
            server_call_delay=_as_float(
                raw.get("server_call_delay"), 0.25, minimum=0.0, maximum=10.0
            ),
            retention_days=_as_int(raw.get("retention_days"), 90, minimum=0, maximum=3650),
            query_default_days=_as_int(raw.get("query_default_days"), 7, minimum=1, maximum=365),
            result_limit=_as_int(raw.get("result_limit"), 50, minimum=1, maximum=100),
            query_wait_seconds=_as_float(
                raw.get("query_wait_seconds"), 3.0, minimum=0.0, maximum=5.0
            ),
            on_query_sync=_as_bool(raw.get("on_query_sync"), True),
            live_capture=_as_bool(raw.get("live_capture"), True),
            store_raw_json=_as_bool(raw.get("store_raw_json"), False),
            timezone=tz,
            max_concurrent_groups=_as_int(
                raw.get("max_concurrent_groups"), 2, minimum=1, maximum=8
            ),
        )

    def is_group_enabled(self, group_id: str | int) -> bool:
        """Return True if the group is allowed under the configured whitelist/blacklist mode."""
        gid = str(group_id)
        if self.group_filter_mode == "blacklist":
            return gid not in self.enabled_groups
        if not self.enabled_groups:
            return True
        return gid in self.enabled_groups
