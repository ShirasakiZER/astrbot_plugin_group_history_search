"""Unit tests for main.py command permissions, platform checks, and group whitelist."""

from __future__ import annotations

import asyncio
import importlib
import sys
import types
from pathlib import Path
from typing import Any

from history_core.models import MessageRecord


def _install_astrbot_stubs(data_dir: Path) -> None:
    """Install minimal astrbot module stubs so main.py can be imported without AstrBot."""
    astrbot_mod = types.ModuleType("astrbot")
    api_mod = types.ModuleType("astrbot.api")
    event_mod = types.ModuleType("astrbot.api.event")
    star_mod = types.ModuleType("astrbot.api.star")

    class _Filter:
        class EventMessageType:
            GROUP_MESSAGE = "group"

        class PermissionType:
            ADMIN = "admin"

        @staticmethod
        def event_message_type(_t: Any):
            return lambda fn: fn

        @staticmethod
        def permission_type(_t: Any):
            return lambda fn: fn

        @staticmethod
        def llm_tool(name: str = ""):
            return lambda fn: fn

        @staticmethod
        def command_group(name: str = ""):
            def _dec(fn: Any):
                class _Group:
                    def command(self, _sub: str = ""):
                        return lambda sub_fn: sub_fn

                return _Group()

            return _dec

    class _Star:
        def __init__(self, context: Any) -> None:
            self.context = context

    class _StarTools:
        @staticmethod
        def get_data_dir() -> Path:
            return data_dir

    class _StubLogger:
        def debug(self, *_args: Any, **_kwargs: Any) -> None:
            return None

        def info(self, *_args: Any, **_kwargs: Any) -> None:
            return None

        def warning(self, *_args: Any, **_kwargs: Any) -> None:
            return None

        def error(self, *_args: Any, **_kwargs: Any) -> None:
            return None

        def exception(self, *_args: Any, **_kwargs: Any) -> None:
            return None

    api_mod.AstrBotConfig = dict  # type: ignore[attr-defined]
    api_mod.logger = _StubLogger()  # type: ignore[attr-defined]
    event_mod.AstrMessageEvent = object  # type: ignore[attr-defined]
    event_mod.filter = _Filter  # type: ignore[attr-defined]
    star_mod.Context = object  # type: ignore[attr-defined]
    star_mod.Star = _Star  # type: ignore[attr-defined]
    star_mod.StarTools = _StarTools  # type: ignore[attr-defined]
    star_mod.register = lambda *args, **kwargs: lambda cls: cls  # type: ignore[attr-defined]

    sys.modules["astrbot"] = astrbot_mod
    sys.modules["astrbot.api"] = api_mod
    sys.modules["astrbot.api.event"] = event_mod
    sys.modules["astrbot.api.star"] = star_mod


class _FakeEvent:
    def __init__(
        self,
        *,
        platform: str = "aiocqhttp",
        group_id: str | None = "777",
        admin: bool = False,
    ) -> None:
        self._platform = platform
        self._group_id = group_id
        self._admin = admin

    def get_platform_name(self) -> str:
        return self._platform

    def get_group_id(self) -> str | None:
        return self._group_id

    def is_admin(self) -> bool:
        return self._admin

    def plain_result(self, text: str) -> str:
        return text


async def _collect(agen: Any) -> list[str]:
    return [item async for item in agen]


def test_command_permissions_and_whitelist_guards(tmp_path: Path) -> None:
    """Reproduces Audit 01: prune requires admin; all commands enforce platform/group/whitelist."""
    _install_astrbot_stubs(tmp_path)
    sys.modules.pop("main", None)
    main_mod = importlib.import_module("main")

    plugin = main_mod.GroupHistoryPlugin(
        context=object(),
        config={"enabled_groups": ["777"], "retention_days": 90},
    )

    async def _run() -> None:
        try:
            # Insert an old message in both disabled group 529 and enabled group 777
            plugin.store.insert_messages(
                [
                    MessageRecord("529", 1, 1, 1_000_000, "1001", "A", "", "old-529"),
                    MessageRecord("777", 1, 1, 1_000_000, "1001", "A", "", "old-777"),
                ]
            )

            # 1) Non-admin in enabled group 777 -> rejected, message intact
            res1 = await _collect(plugin.cmd_prune(_FakeEvent(group_id="777", admin=False)))
            assert "管理员" in res1[0]
            assert plugin.store.query_messages("777", 0, 2_000_000_000)[1] == 1

            # 2) Admin in disabled group 529 -> rejected, message intact
            res2 = await _collect(plugin.cmd_prune(_FakeEvent(group_id="529", admin=True)))
            assert "未启用" in res2[0]
            assert plugin.store.query_messages("529", 0, 2_000_000_000)[1] == 1

            # 3) Admin on non-aiocqhttp platform or private chat -> rejected
            res3 = await _collect(
                plugin.cmd_prune(_FakeEvent(platform="telegram", group_id="777", admin=True))
            )
            assert "不支持" in res3[0]
            res4 = await _collect(plugin.cmd_prune(_FakeEvent(group_id=None, admin=True)))
            assert "群聊" in res4[0]

            # 4) Status and backfill also reject disabled groups
            res_st = await _collect(plugin.cmd_status(_FakeEvent(group_id="529", admin=True)))
            assert "未启用" in res_st[0]
            res_bf = await _collect(
                plugin.cmd_backfill(_FakeEvent(group_id="529", admin=True), "1d")
            )
            assert "未启用" in res_bf[0]

            # 5) Admin in enabled group 777 -> succeeds and prunes old message
            res5 = await _collect(plugin.cmd_prune(_FakeEvent(group_id="777", admin=True)))
            assert "删除 1 条消息" in res5[0]
            assert plugin.store.query_messages("777", 0, 2_000_000_000)[1] == 0
        finally:
            await plugin.terminate()

    asyncio.run(_run())


def test_group_filter_whitelist_and_blacklist_modes() -> None:
    from history_core.config import PluginConfig

    # Whitelist empty -> allow all
    cfg_wl_empty = PluginConfig.from_mapping(
        {"group_filter_mode": "whitelist", "enabled_groups": []}
    )
    assert cfg_wl_empty.is_group_enabled("111") is True

    # Whitelist populated -> only listed groups allowed
    cfg_wl = PluginConfig.from_mapping(
        {"group_filter_mode": "whitelist", "enabled_groups": ["111", "222"]}
    )
    assert cfg_wl.is_group_enabled("111") is True
    assert cfg_wl.is_group_enabled("333") is False

    # Blacklist populated -> listed groups blocked, others allowed
    cfg_bl = PluginConfig.from_mapping(
        {"group_filter_mode": "blacklist", "enabled_groups": ["111"]}
    )
    assert cfg_bl.is_group_enabled("111") is False
    assert cfg_bl.is_group_enabled("222") is True

    # Blacklist empty -> allow all
    cfg_bl_empty = PluginConfig.from_mapping(
        {"group_filter_mode": "blacklist", "enabled_groups": []}
    )
    assert cfg_bl_empty.is_group_enabled("111") is True

    # Comma-separated (half-width & full-width) paste in blacklist must block both groups
    cfg_comma = PluginConfig.from_mapping(
        {"group_filter_mode": "blacklist", "enabled_groups": ["529,777"]}
    )
    assert cfg_comma.is_group_enabled("529") is False
    assert cfg_comma.is_group_enabled("777") is False
    assert cfg_comma.is_group_enabled("888") is True
    assert cfg_comma.config_warnings

    cfg_cn_comma = PluginConfig.from_mapping(
        {"group_filter_mode": "blacklist", "enabled_groups": ["529，777"]}
    )
    assert cfg_cn_comma.is_group_enabled("529") is False
    assert cfg_cn_comma.is_group_enabled("777") is False

    # Blank-only or non-numeric non-empty list must fail closed (never silently allow all)
    cfg_blank = PluginConfig.from_mapping(
        {"group_filter_mode": "blacklist", "enabled_groups": [" "]}
    )
    assert cfg_blank.is_group_enabled("529") is False
    assert cfg_blank.is_group_enabled("777") is False
    assert cfg_blank.config_warnings

    # Legacy config omitting group_filter_mode defaults to whitelist
    cfg_legacy = PluginConfig.from_mapping({"enabled_groups": ["529"]})
    assert cfg_legacy.group_filter_mode == "whitelist"
    assert cfg_legacy.is_group_enabled("529") is True
    assert cfg_legacy.is_group_enabled("777") is False

    # Unknown group_filter_mode must fail closed rather than silently falling back
    cfg_bad_mode = PluginConfig.from_mapping(
        {"group_filter_mode": "unknown_mode", "enabled_groups": ["529"]}
    )
    assert cfg_bad_mode.is_group_enabled("529") is False
    assert cfg_bad_mode.is_group_enabled("777") is False
    assert cfg_bad_mode.config_warnings

    # Full-width digits and leading zeros normalize to canonical decimal group IDs
    cfg_fullwidth = PluginConfig.from_mapping(
        {"group_filter_mode": "blacklist", "enabled_groups": ["５２９"]}
    )
    assert cfg_fullwidth.enabled_groups == ["529"]
    assert cfg_fullwidth.is_group_enabled("529") is False
    assert cfg_fullwidth.is_group_enabled("777") is True

    cfg_leading_zero = PluginConfig.from_mapping(
        {"group_filter_mode": "blacklist", "enabled_groups": ["0529"]}
    )
    assert cfg_leading_zero.enabled_groups == ["529"]
    assert cfg_leading_zero.is_group_enabled("529") is False
    assert cfg_leading_zero.is_group_enabled("777") is True

    # Mixed valid + invalid entry in blacklist (e.g. ["777", "529x"]) must fail closed
    cfg_mixed_invalid = PluginConfig.from_mapping(
        {"group_filter_mode": "blacklist", "enabled_groups": ["777", "529x"]}
    )
    assert cfg_mixed_invalid.is_group_enabled("529") is False
    assert cfg_mixed_invalid.is_group_enabled("777") is False
    assert any("529x" in w for w in cfg_mixed_invalid.config_warnings)
