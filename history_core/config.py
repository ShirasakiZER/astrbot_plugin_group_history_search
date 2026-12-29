"""Configuration dataclass with safe defaults and bounds clamping."""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from .log import get_logger

logger = get_logger(__name__)

_GROUP_SPLIT_RE = re.compile(r"[,，;；\s]+")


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


def _normalize_group_id(token: str) -> str | None:
    """Normalize a QQ group ID token (including full-width digits / leading zeros) to canonical decimal."""
    nfkc = unicodedata.normalize("NFKC", token).strip()
    if not nfkc or not nfkc.isascii() or not nfkc.isdigit():
        return None
    val = int(nfkc)
    if val <= 0:
        return None
    return str(val)


def _parse_group_list(value: Any) -> tuple[list[str], list[str], bool, bool]:
    """Parse enabled_groups, splitting comma/whitespace-separated entries and validating digits.

    Returns ``(groups, warnings, has_fatal_error, has_invalid_token)``.
    - An explicitly empty list ``[]`` (or ``None``) is valid and means "allow all groups".
    - A non-empty list containing only blank/invalid entries sets ``has_fatal_error=True``
      so misconfiguration fails closed rather than silently enabling all groups.
    """
    if value is None:
        return [], [], False, False
    if isinstance(value, str):
        raw_items: list[Any] = [value]
    elif isinstance(value, (list, tuple, set)):
        raw_items = list(value)
    else:
        return (
            [],
            [f"enabled_groups 类型无效（{type(value).__name__}），已暂停群采集以防误放行"],
            True,
            True,
        )

    if not raw_items:
        return [], [], False, False

    parsed: list[str] = []
    seen: set[str] = set()
    warnings: list[str] = []
    has_invalid_token = False

    for item in raw_items:
        raw_text = str(item)
        stripped = raw_text.strip()
        if not stripped:
            warnings.append("enabled_groups 包含空白项，请删除空白项并每项填写一个纯数字 QQ 群号")
            continue

        tokens = [t for t in _GROUP_SPLIT_RE.split(stripped) if t]
        if len(tokens) > 1:
            warnings.append(
                f"enabled_groups 项 '{stripped}' 包含多个分隔符，已自动拆分为 {len(tokens)} 个群号；建议每项只填一个群号"
            )

        for token in tokens:
            canonical = _normalize_group_id(token)
            if canonical is None:
                has_invalid_token = True
                warnings.append(
                    f"enabled_groups 包含无效群号 '{token}'（群号必须为正整数），请修正"
                )
                continue
            if canonical != token:
                warnings.append(
                    f"enabled_groups 项 '{token}' 已规范化为标准十进制群号 '{canonical}'"
                )
            if canonical not in seen:
                seen.add(canonical)
                parsed.append(canonical)

    has_fatal_error = len(parsed) == 0
    if has_fatal_error:
        warnings.append(
            "enabled_groups 非空但未解析出任何有效 QQ 群号，已自动暂停群采集以防误放行所有群"
        )
    return parsed, warnings, has_fatal_error, has_invalid_token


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
    auto_warmup_days: int = 3
    auto_sync_interval_hours: float = 6.0
    store_raw_json: bool = False
    timezone: str = "Asia/Shanghai"
    max_concurrent_groups: int = 2
    config_warnings: list[str] = field(default_factory=list)
    _filter_invalid: bool = False

    def __post_init__(self) -> None:
        raw_mode = self.group_filter_mode
        if raw_mode is None or str(raw_mode).strip() == "":
            self.group_filter_mode = "whitelist"
        else:
            normalized_mode = str(raw_mode).strip().lower()
            if normalized_mode in {"whitelist", "blacklist"}:
                self.group_filter_mode = normalized_mode
            else:
                self.group_filter_mode = normalized_mode
                self._filter_invalid = True
                msg = (
                    f"未知的 group_filter_mode='{raw_mode}'（仅支持 whitelist / blacklist），"
                    "已暂停群采集以防误放行"
                )
                if msg not in self.config_warnings:
                    self.config_warnings.append(msg)

        # Normalize direct Python-side construction too (e.g. PluginConfig(enabled_groups=["529,777"])).
        groups, group_warnings, fatal_groups, has_invalid_token = _parse_group_list(
            self.enabled_groups
        )
        self.enabled_groups = groups
        for w in group_warnings:
            if w not in self.config_warnings:
                self.config_warnings.append(w)
        if fatal_groups or (self.group_filter_mode == "blacklist" and has_invalid_token):
            self._filter_invalid = True
            if self.group_filter_mode == "blacklist" and has_invalid_token:
                bl_msg = (
                    "黑名单包含无效群号，已暂停群采集以防误放行目标群，请修正 enabled_groups 后重载"
                )
                if bl_msg not in self.config_warnings:
                    self.config_warnings.append(bl_msg)

        for w in self.config_warnings:
            logger.warning("GroupHistory[config]: %s", w)

        # Inclusive-anchor OneBot pagination requires page_size >= 2 to advance backward.
        self.page_size = max(2, min(200, int(self.page_size)))
        self.auto_warmup_days = max(0, min(30, int(self.auto_warmup_days)))
        self.auto_sync_interval_hours = max(0.0, min(168.0, float(self.auto_sync_interval_hours)))

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any] | None) -> PluginConfig:
        """Create a validated PluginConfig from a mapping (e.g. AstrBotConfig)."""
        if not isinstance(raw, Mapping):
            return cls()

        tz = str(raw.get("timezone") or "Asia/Shanghai").strip() or "Asia/Shanghai"
        raw_mode = raw.get("group_filter_mode")
        mode = "whitelist" if raw_mode is None or str(raw_mode).strip() == "" else str(raw_mode)

        groups, warnings, fatal_groups, has_invalid_token = _parse_group_list(
            raw.get("enabled_groups")
        )
        is_blacklist_invalid = mode.strip().lower() == "blacklist" and has_invalid_token
        if is_blacklist_invalid:
            warnings.append(
                "黑名单包含无效群号，已暂停群采集以防误放行目标群，请修正 enabled_groups 后重载"
            )
        return cls(
            group_filter_mode=mode,
            enabled_groups=groups,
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
            auto_warmup_days=_as_int(raw.get("auto_warmup_days"), 3, minimum=0, maximum=30),
            auto_sync_interval_hours=_as_float(
                raw.get("auto_sync_interval_hours"), 6.0, minimum=0.0, maximum=168.0
            ),
            store_raw_json=_as_bool(raw.get("store_raw_json"), False),
            timezone=tz,
            max_concurrent_groups=_as_int(
                raw.get("max_concurrent_groups"), 2, minimum=1, maximum=8
            ),
            config_warnings=warnings,
            _filter_invalid=fatal_groups or is_blacklist_invalid,
        )

    def is_group_enabled(self, group_id: str | int) -> bool:
        """Return True if the group is allowed under the configured whitelist/blacklist mode."""
        if self._filter_invalid:
            return False
        raw_gid = str(group_id).strip()
        gid = _normalize_group_id(raw_gid) or raw_gid
        if self.group_filter_mode == "blacklist":
            return gid not in self.enabled_groups
        if not self.enabled_groups:
            return True
        return gid in self.enabled_groups
