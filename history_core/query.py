"""Time parsing, local-only query execution, gap detection, and LLM output formatting."""

from __future__ import annotations

import re
import time
from datetime import datetime, timedelta, timezone, tzinfo
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .config import PluginConfig
from .models import JOB_PRIORITY_HIGH, QueryResult
from .store import HistoryStore
from .worker import SyncWorker

_DATE_ONLY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_RELATIVE_RE = re.compile(r"^(\d+)\s*([hdwm])$", re.IGNORECASE)


def resolve_tz(tz_name: str) -> tzinfo:
    """Resolve an IANA timezone name with safe fallback when tzdata is absent."""
    try:
        return ZoneInfo(tz_name)
    except ZoneInfoNotFoundError:
        if tz_name in {"Asia/Shanghai", "Asia/Chongqing", "Asia/Harbin", "PRC"}:
            return timezone(timedelta(hours=8))
        return timezone.utc


def format_timestamp(ts: int, tz_name: str = "Asia/Shanghai") -> str:
    """Format a Unix timestamp as YYYY-MM-DD HH:MM in the configured timezone."""
    dt = datetime.fromtimestamp(int(ts), tz=resolve_tz(tz_name))
    return dt.strftime("%Y-%m-%d %H:%M")


def parse_single_time(
    raw: str,
    *,
    tz: tzinfo,
    now_dt: datetime,
    is_end: bool = False,
) -> int:
    """Parse an ISO-8601 datetime, date string, Unix timestamp, or simple relative token."""
    text = raw.strip()
    if not text:
        raise ValueError("时间字符串为空")

    # Unix timestamp (seconds)
    if text.isdigit() and len(text) >= 9:
        return int(text)

    lowered = text.lower()
    if lowered == "now":
        return int(now_dt.timestamp())
    if lowered == "today":
        base = now_dt.replace(hour=0, minute=0, second=0, microsecond=0)
        if is_end:
            base = base.replace(hour=23, minute=59, second=59)
        return int(base.timestamp())
    if lowered == "yesterday":
        base = (now_dt - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        if is_end:
            base = base.replace(hour=23, minute=59, second=59)
        return int(base.timestamp())

    rel_match = _RELATIVE_RE.match(text)
    if rel_match:
        amount = int(rel_match.group(1))
        unit = rel_match.group(2).lower()
        if unit == "m":
            delta = timedelta(minutes=amount)
        elif unit == "h":
            delta = timedelta(hours=amount)
        elif unit == "d":
            delta = timedelta(days=amount)
        else:
            delta = timedelta(weeks=amount)
        return int((now_dt - delta).timestamp())

    # ISO-8601 date or datetime
    iso_candidate = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
    if _DATE_ONLY_RE.match(iso_candidate):
        dt = datetime.fromisoformat(iso_candidate)
        if is_end:
            dt = dt.replace(hour=23, minute=59, second=59)
        dt = dt.replace(tzinfo=tz)
        return int(dt.timestamp())

    try:
        dt = datetime.fromisoformat(iso_candidate)
    except ValueError as exc:
        raise ValueError(
            f"无法解析时间 '{raw}'，请使用 ISO 8601 格式（如 2026-12-24 或 2026-12-24T10:00:00）"
        ) from exc

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=tz)
    return int(dt.timestamp())


def parse_time_range(
    start: str | None,
    end: str | None,
    *,
    default_days: int = 7,
    tz_name: str = "Asia/Shanghai",
    now_ts: int | None = None,
) -> tuple[int, int]:
    """Normalize optional start/end arguments into a validated (start_ts, end_ts) pair."""
    tz = resolve_tz(tz_name)
    now_val = int(now_ts if now_ts is not None else time.time())
    now_dt = datetime.fromtimestamp(now_val, tz=tz)

    if end and end.strip():
        end_ts = parse_single_time(end, tz=tz, now_dt=now_dt, is_end=True)
    else:
        end_ts = now_val

    if start and start.strip():
        start_ts = parse_single_time(start, tz=tz, now_dt=now_dt, is_end=False)
    else:
        start_ts = end_ts - max(1, int(default_days)) * 86400

    if start_ts > end_ts:
        raise ValueError(
            f"开始时间 ({format_timestamp(start_ts, tz_name)}) 不能晚于结束时间 ({format_timestamp(end_ts, tz_name)})"
        )
    return start_ts, end_ts


class QueryService:
    """Fast local-DB search service that schedules background backfill on coverage gaps."""

    def __init__(
        self,
        store: HistoryStore,
        config: PluginConfig,
        worker: SyncWorker | None = None,
    ) -> None:
        self.store = store
        self.config = config
        self.worker = worker

    async def search(
        self,
        group_id: str,
        *,
        query: str | None = None,
        start: str | None = None,
        end: str | None = None,
        user_id: str | None = None,
        limit: int | None = None,
        now_ts: int | None = None,
    ) -> QueryResult:
        """Query local SQLite history and enqueue background sync for any missing coverage."""
        now_val = int(now_ts if now_ts is not None else time.time())
        start_ts, end_ts = parse_time_range(
            start,
            end,
            default_days=self.config.query_default_days,
            tz_name=self.config.timezone,
            now_ts=now_val,
        )
        effective_limit = max(
            1,
            min(100, int(limit) if limit is not None else self.config.result_limit),
        )

        # Future timestamps cannot be backfilled; evaluate coverage up to now_val.
        coverage_end = min(end_ts, now_val)
        missing = (
            self.store.compute_missing_ranges(group_id, start_ts, coverage_end)
            if coverage_end >= start_ts
            else []
        )

        queued = False
        first_job_id: int | None = None
        if missing and self.config.on_query_sync:
            for rng in missing:
                job, _ = self.store.enqueue_job(
                    group_id,
                    rng.start_ts,
                    rng.end_ts,
                    now_ts=now_val,
                    priority=JOB_PRIORITY_HIGH,
                )
                if first_job_id is None:
                    first_job_id = job.id
                queued = True
            if self.worker is not None:
                self.worker.notify()
                if first_job_id is not None and self.config.query_wait_seconds > 0:
                    await self.worker.wait_for_job(
                        first_job_id,
                        timeout=min(self.config.query_wait_seconds, 5.0),
                    )
                    missing = (
                        self.store.compute_missing_ranges(group_id, start_ts, coverage_end)
                        if coverage_end >= start_ts
                        else []
                    )

        messages, total_matched = self.store.query_messages(
            group_id,
            start_ts,
            end_ts,
            keyword=query,
            user_id=user_id,
            limit=effective_limit,
        )
        coverage_status = "full" if not missing else "partial"

        return QueryResult(
            messages=messages,
            total_matched=total_matched,
            start_ts=start_ts,
            end_ts=end_ts,
            coverage_status=coverage_status,
            missing_ranges=missing,
            queued=queued and bool(missing),
        )

    def format_result(self, result: QueryResult, *, max_text_len: int = 400) -> str:
        """Render a QueryResult into concise, explicit text for LLM consumption."""
        tz_name = self.config.timezone
        start_str = format_timestamp(result.start_ts, tz_name)
        end_str = format_timestamp(result.end_ts, tz_name)

        lines: list[str] = [
            f"查询范围: {start_str} ~ {end_str}",
            f"命中条数: {result.total_matched}（已返回 {len(result.messages)} 条）",
            f"coverage: {result.coverage_status} | queued: {str(result.queued).lower()}",
        ]

        if result.missing_ranges:
            missing_desc = ", ".join(
                f"{format_timestamp(r.start_ts, tz_name)} ~ {format_timestamp(r.end_ts, tz_name)}"
                for r in result.missing_ranges
            )
            lines.append(f"missing_ranges: [{missing_desc}]")
            if result.queued:
                lines.append(
                    "注意：当前结果不完整，缺失区间已排入后台补数，请如实告知用户目前仅能看到已缓存部分，稍后可再查。"
                )
            else:
                lines.append(
                    "注意：当前结果不完整，存在未覆盖的历史区间，请如实告知用户目前仅能看到已缓存部分。"
                )

        if not result.messages:
            lines.append("（该范围内暂无匹配的本地缓存消息）")
            return "\n".join(lines)

        lines.append("--- 聊天记录 ---")
        for msg in result.messages:
            ts_str = format_timestamp(msg.time, tz_name)
            content = msg.text.replace("\r\n", "\n").replace("\n", " ").strip()
            if len(content) > max_text_len:
                content = content[:max_text_len] + "…"
            if not content:
                content = "[空消息]"
            lines.append(f"[{ts_str}] {msg.display_name}({msg.user_id}): {content}")

        return "\n".join(lines)
