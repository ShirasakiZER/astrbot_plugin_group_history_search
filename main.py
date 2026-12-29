"""AstrBot plugin entry point for astrbot_plugin_group_history_search."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any

from astrbot.api import AstrBotConfig, logger
from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.star import Context, Star, StarTools, register

try:
    from .history_core import (
        JOB_PRIORITY_HIGH,
        HistoryStore,
        MessageRecord,
        OneBotFetcher,
        PluginConfig,
        QueryService,
        SyncWorker,
        format_timestamp,
        parse_time_range,
        set_host_logger,
    )
    from .history_core.models import normalize_onebot_message
except ImportError:
    from history_core import (  # type: ignore[no-redef]
        JOB_PRIORITY_HIGH,
        HistoryStore,
        MessageRecord,
        OneBotFetcher,
        PluginConfig,
        QueryService,
        SyncWorker,
        format_timestamp,
        parse_time_range,
        set_host_logger,
    )
    from history_core.models import normalize_onebot_message  # type: ignore[no-redef]


@register(
    "astrbot_plugin_group_history_search",
    "ShirasakiZER",
    "给 LLM 按关键词、时间范围、发言人查询当前 QQ 群聊记录。本地 SQLite 缓存，查询秒回；缺失数据后台回填，可断点续传。",
    "1.1.0",
    "https://github.com/ShirasakiZER/astrbot_plugin_group_history_search",
)
class GroupHistoryPlugin(Star):
    """AstrBot plugin providing fast local QQ group history search and background backfill."""

    def __init__(self, context: Context, config: AstrBotConfig | None = None) -> None:
        super().__init__(context)
        set_host_logger(logger)
        self.raw_config = config
        self.plugin_config = PluginConfig.from_mapping(config)
        self._onebot_client: Any = None

        data_dir = Path(StarTools.get_data_dir())
        data_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = data_dir / "history.db"

        self.store = HistoryStore(self.db_path)
        recovered = self.store.recover_running_jobs()
        if recovered:
            logger.info("GroupHistory[init]: recovered %d interrupted sync job(s)", recovered)

        self.fetcher = OneBotFetcher(
            self._resolve_onebot_client,
            store_raw_json=self.plugin_config.store_raw_json,
        )
        self.worker = SyncWorker(self.store, self.fetcher, self.plugin_config)
        self.query_service = QueryService(self.store, self.plugin_config, self.worker)

        self._try_start_worker()

    def _try_start_worker(self) -> None:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return
        self.worker.start()

    def _capture_client_from_event(self, event: AstrMessageEvent) -> None:
        if event.get_platform_name() != "aiocqhttp":
            return
        bot = getattr(event, "bot", None)
        if bot is not None and hasattr(bot, "call_action"):
            self._onebot_client = bot

    def _resolve_onebot_client(self) -> Any:
        if self._onebot_client is not None:
            return self._onebot_client

        # Fallback: inspect registered aiocqhttp platform adapter via context if available.
        platform_manager = getattr(self.context, "platform_manager", None)
        if platform_manager is not None:
            get_insts = getattr(platform_manager, "get_insts", None)
            if callable(get_insts):
                for inst in get_insts():
                    meta = getattr(inst, "meta", None)
                    meta_obj = meta() if callable(meta) else meta
                    name = getattr(meta_obj, "name", "")
                    if name == "aiocqhttp":
                        get_client = getattr(inst, "get_client", None)
                        client = (
                            get_client() if callable(get_client) else getattr(inst, "bot", None)
                        )
                        if client is not None and hasattr(client, "call_action"):
                            self._onebot_client = client
                            return client
        return None

    def _extract_live_record(self, event: AstrMessageEvent, group_id: str) -> MessageRecord | None:
        msg_obj = getattr(event, "message_obj", None)
        raw_payload = getattr(msg_obj, "raw_message", None)
        if isinstance(raw_payload, dict):
            rec, _ = normalize_onebot_message(
                group_id,
                raw_payload,
                store_raw_json=self.plugin_config.store_raw_json,
            )
            if rec is not None:
                return rec

        # Fallback if raw_message is not a OneBot dict
        msg_id_raw = getattr(msg_obj, "message_id", None)
        try:
            msg_id = int(msg_id_raw) if msg_id_raw is not None else None
        except (TypeError, ValueError):
            msg_id = None
        if msg_id is None:
            return None

        ts_raw = getattr(msg_obj, "timestamp", None)
        try:
            ts = int(ts_raw) if ts_raw else int(time.time())
        except (TypeError, ValueError):
            ts = int(time.time())

        sender = getattr(msg_obj, "sender", None)
        user_id = str(getattr(sender, "user_id", "") or event.get_sender_id() or "")
        nickname = str(getattr(sender, "nickname", "") or event.get_sender_name() or "")
        text = str(getattr(msg_obj, "message_str", "") or event.message_str or "").strip()

        return MessageRecord(
            group_id=str(group_id),
            seq=msg_id,
            message_id=msg_id,
            time=ts,
            user_id=user_id,
            nickname=nickname,
            card="",
            text=text,
            raw_json=None,
        )

    # ------------------------------------------------------------------
    # Passive live message collector
    # ------------------------------------------------------------------

    @filter.event_message_type(filter.EventMessageType.GROUP_MESSAGE)
    async def on_group_message(self, event: AstrMessageEvent) -> None:
        """Passively cache incoming aiocqhttp group messages into local SQLite."""
        try:
            self._try_start_worker()
            if event.get_platform_name() != "aiocqhttp":
                return

            self._capture_client_from_event(event)
            group_id = event.get_group_id()
            if not group_id or not self.plugin_config.is_group_enabled(group_id):
                return

            gid = str(group_id)
            if self.plugin_config.live_capture:
                record = self._extract_live_record(event, gid)
                if record is not None:
                    self.store.insert_messages([record])

            # Proactively warm up recent history for active groups with no coverage yet.
            self.worker.schedule_warmup_if_needed(gid)
        except Exception as exc:
            logger.debug("GroupHistory[live]: failed to capture group message: %s", exc)

    # ------------------------------------------------------------------
    # LLM Tool
    # ------------------------------------------------------------------

    @filter.llm_tool(name="search_group_history")
    async def search_group_history(
        self,
        event: AstrMessageEvent,
        query: str = "",
        start: str = "",
        end: str = "",
        user_id: str = "",
        limit: int = 0,
    ) -> str:
        """按关键词、时间范围或发言人查询当前 QQ 群的历史聊天记录。
        仅读取本地缓存，缺失的历史区间会自动排入后台补数并在结果中明确标注 coverage=partial。

        Args:
            query(string): 可选，搜索关键词（支持中文子串匹配），留空表示按时间拉取记录
            start(string): 可选，起始时间，支持 ISO 8601（如 2026-12-23 或 2026-12-23T10:00:00）或相对时间（如 24h、7d、today、yesterday）
            end(string): 可选，结束时间，支持 ISO 8601，留空默认为当前时间
            user_id(string): 可选，按发言人 QQ 号过滤
            limit(number): 可选，最多返回条数（1-100，默认使用插件配置）
        """
        try:
            self._try_start_worker()
            if event.get_platform_name() != "aiocqhttp":
                return "当前平台不支持 QQ 群聊记录查询（仅支持 aiocqhttp / OneBot v11）。"

            self._capture_client_from_event(event)
            group_id = event.get_group_id()
            if not group_id:
                return "当前不在群聊会话中，无法查询群聊历史记录。"

            if not self.plugin_config.is_group_enabled(group_id):
                return f"当前群（{group_id}）未启用群聊记录查询（请检查黑白名单配置）。"

            effective_limit = limit if isinstance(limit, int) and limit > 0 else None
            result = await self.query_service.search(
                str(group_id),
                query=query or None,
                start=start or None,
                end=end or None,
                user_id=user_id or None,
                limit=effective_limit,
            )
            return self.query_service.format_result(result)
        except ValueError as exc:
            return f"查询参数错误：{exc}"
        except Exception as exc:
            logger.exception("GroupHistory[tool]: search_group_history failed: %s", exc)
            return f"查询群聊记录时发生内部错误：{exc}"

    # ------------------------------------------------------------------
    # Manual commands: /群记录 状态 | 补 | 清理
    # ------------------------------------------------------------------

    def _validate_group_command(
        self,
        event: AstrMessageEvent,
        *,
        require_admin: bool = False,
    ) -> tuple[str | None, str | None]:
        """Validate platform, group scope, whitelist, and optional admin permission."""
        if event.get_platform_name() != "aiocqhttp":
            return None, "当前平台不支持 QQ 群聊记录管理（仅支持 aiocqhttp / OneBot v11）。"

        group_id = event.get_group_id()
        if not group_id:
            return None, "请在群聊中使用此命令。"

        if not self.plugin_config.is_group_enabled(group_id):
            if self.plugin_config.config_warnings:
                return (
                    None,
                    f"当前群（{group_id}）未启用群聊记录缓存，且检测到配置告警："
                    + "；".join(self.plugin_config.config_warnings[:2]),
                )
            return None, f"当前群（{group_id}）未启用群聊记录缓存。"

        if require_admin:
            is_admin_fn = getattr(event, "is_admin", None)
            is_admin = bool(is_admin_fn()) if callable(is_admin_fn) else False
            if not is_admin:
                return None, "仅机器人管理员可执行此操作。"

        return str(group_id), None

    @filter.command_group("群记录")
    def group_history_cmd(self) -> None:
        """群聊记录管理指令组。"""

    @group_history_cmd.command("状态")
    @filter.event_message_type(filter.EventMessageType.GROUP_MESSAGE)
    async def cmd_status(self, event: AstrMessageEvent):
        """查看当前群的本地缓存、覆盖区间和后台任务状态。"""
        self._try_start_worker()
        self._capture_client_from_event(event)
        group_id, err = self._validate_group_command(event)
        if err or not group_id:
            yield event.plain_result(err or "无法执行此命令。")
            return

        tz = self.plugin_config.timezone
        stats = self.store.get_group_stats(group_id)
        lines = [
            f"群 {group_id} 本地记录状态：",
            f"- 缓存消息数：{stats['message_count']}（FTS5: {'开启' if stats['fts_enabled'] else '关闭'}）",
        ]
        if stats["min_time"] and stats["max_time"]:
            lines.append(
                f"- 消息时间跨度：{format_timestamp(stats['min_time'], tz)} ~ {format_timestamp(stats['max_time'], tz)}"
            )
        else:
            lines.append("- 消息时间跨度：暂无")

        coverage = stats["coverage"]
        if coverage:
            cov_text = "\n".join(
                f"  · {format_timestamp(r.start_ts, tz)} ~ {format_timestamp(r.end_ts, tz)}"
                for r in coverage[-5:]
            )
            lines.append(f"- 已确认覆盖区间（共 {len(coverage)} 段）：\n{cov_text}")
        else:
            lines.append("- 已确认覆盖区间：暂无")

        jobs = stats["recent_jobs"]
        if jobs:
            job_text = "\n".join(
                f"  · #{j.id} [{j.state}] {format_timestamp(j.want_from, tz)} ~ {format_timestamp(j.want_to, tz)}"
                + (f" (cursor={j.cursor_seq})" if j.cursor_seq else "")
                + (f" err={j.error}" if j.error else "")
                for j in jobs
            )
            lines.append(f"- 最近后台任务：\n{job_text}")

        yield event.plain_result("\n".join(lines))

    @group_history_cmd.command("补")
    @filter.event_message_type(filter.EventMessageType.GROUP_MESSAGE)
    async def cmd_backfill(self, event: AstrMessageEvent, time_spec: str = ""):
        """手动排队补拉指定时间窗口：/群记录 补 2026-12-20..2026-12-24 或 /群记录 补 3d"""
        self._try_start_worker()
        self._capture_client_from_event(event)
        group_id, err = self._validate_group_command(event)
        if err or not group_id:
            yield event.plain_result(err or "无法执行此命令。")
            return

        spec = (time_spec or "").strip()
        if not spec:
            yield event.plain_result(
                "用法：/群记录 补 <起>..<止>（如 /群记录 补 2026-12-20..2026-12-24 或 /群记录 补 3d）"
            )
            return

        try:
            if ".." in spec:
                start_raw, end_raw = spec.split("..", 1)
                start_ts, end_ts = parse_time_range(
                    start_raw.strip() or None,
                    end_raw.strip() or None,
                    default_days=self.plugin_config.query_default_days,
                    tz_name=self.plugin_config.timezone,
                )
            else:
                start_ts, end_ts = parse_time_range(
                    spec,
                    None,
                    default_days=self.plugin_config.query_default_days,
                    tz_name=self.plugin_config.timezone,
                )
        except ValueError as exc:
            yield event.plain_result(f"时间范围解析失败：{exc}")
            return

        now_ts = int(time.time())
        end_ts = min(end_ts, now_ts)
        if end_ts < start_ts:
            yield event.plain_result("指定时间范围在未来，无需补拉。")
            return

        job, created = self.store.enqueue_job(
            group_id,
            start_ts,
            end_ts,
            now_ts=now_ts,
            priority=JOB_PRIORITY_HIGH,
        )
        self.worker.notify()
        tz = self.plugin_config.timezone
        action_word = "已排入后台任务" if created else "已有覆盖该窗口的活动任务"
        yield event.plain_result(
            f"{action_word} #{job.id}：{format_timestamp(job.want_from, tz)} ~ {format_timestamp(job.want_to, tz)}（状态：{job.state}）"
        )

    @group_history_cmd.command("清理")
    @filter.permission_type(filter.PermissionType.ADMIN)
    @filter.event_message_type(filter.EventMessageType.GROUP_MESSAGE)
    async def cmd_prune(self, event: AstrMessageEvent, days: int = 0):
        """清理当前群超过保留天数的旧记录（仅机器人管理员）：/群记录 清理 [天数]"""
        group_id, err = self._validate_group_command(event, require_admin=True)
        if err or not group_id:
            yield event.plain_result(err or "无法执行此命令。")
            return

        keep_days = (
            days if isinstance(days, int) and days > 0 else self.plugin_config.retention_days
        )
        if keep_days <= 0:
            yield event.plain_result("保留天数为 0，请指定天数，例如：/群记录 清理 90")
            return

        cutoff_ts = int(time.time()) - keep_days * 86400
        deleted_msgs, trimmed_cov = self.store.prune_before(cutoff_ts, group_id=group_id)
        tz = self.plugin_config.timezone
        yield event.plain_result(
            f"已清理群 {group_id} 在 {format_timestamp(cutoff_ts, tz)} 之前的缓存："
            f"删除 {deleted_msgs} 条消息，调整 {trimmed_cov} 条覆盖区间。"
        )

    async def terminate(self) -> None:
        """Stop background worker and close SQLite connection cleanly."""
        await self.worker.stop()
        self.store.close()
        logger.info("GroupHistory[terminate]: worker stopped and SQLite closed.")
