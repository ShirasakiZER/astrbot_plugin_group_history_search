"""Data models and OneBot v11 message normalization utilities."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, Literal

_CQ_TAG_RE = re.compile(r"\[CQ:([a-zA-Z0-9_-]+)(?:,([^\]]*))?\]")


@dataclass(slots=True)
class MessageRecord:
    """Normalized group chat message stored in SQLite."""

    group_id: str
    seq: int
    message_id: int | None
    time: int
    user_id: str
    nickname: str
    card: str
    text: str
    raw_json: str | None = None

    @property
    def display_name(self) -> str:
        """Prefer group card over nickname, falling back to user_id."""
        if self.card and self.card.strip():
            return self.card.strip()
        if self.nickname and self.nickname.strip():
            return self.nickname.strip()
        return self.user_id or "未知用户"


@dataclass(slots=True, frozen=True)
class TimeRange:
    """Closed Unix-second timestamp interval [start_ts, end_ts]."""

    start_ts: int
    end_ts: int


JOB_PRIORITY_HIGH = 0
JOB_PRIORITY_LOW = 10


@dataclass(slots=True)
class SyncJob:
    """Persistent background backfill job."""

    id: int
    group_id: str
    want_from: int
    want_to: int
    cursor_seq: int | None
    state: str
    error: str | None
    updated_at: int
    priority: int = JOB_PRIORITY_LOW


@dataclass(slots=True)
class QueryResult:
    """Structured result returned by QueryService."""

    messages: list[MessageRecord]
    total_matched: int
    start_ts: int
    end_ts: int
    coverage_status: Literal["full", "partial"]
    missing_ranges: list[TimeRange]
    queued: bool


def _unescape_cq(text: str) -> str:
    return (
        text.replace("&#91;", "[").replace("&#93;", "]").replace("&#44;", ",").replace("&amp;", "&")
    )


def _format_cq_match(match: re.Match[str]) -> str:
    seg_type = match.group(1)
    params_str = match.group(2) or ""
    params: dict[str, str] = {}
    for item in params_str.split(","):
        if "=" in item:
            key, val = item.split("=", 1)
            params[key.strip()] = _unescape_cq(val)

    if seg_type == "at":
        qq = params.get("qq", "")
        name = params.get("name", "")
        if qq == "all":
            return "@全体成员"
        return f"@{name or qq}"
    if seg_type == "image":
        summary = params.get("summary", "").strip()
        return summary if summary else "[图片]"
    if seg_type == "face":
        return "[表情]"
    if seg_type == "reply":
        return "[回复]"
    if seg_type == "forward":
        return "[合并转发]"
    if seg_type == "record":
        return "[语音]"
    if seg_type == "video":
        return "[视频]"
    if seg_type == "file":
        name = params.get("file", "") or params.get("name", "")
        return f"[文件:{name}]" if name else "[文件]"
    if seg_type == "json":
        return "[卡片消息]"
    return f"[{seg_type}]"


def extract_plain_text(
    message: Any = None,
    raw_message: str | None = None,
) -> str:
    """Extract compact readable plain text from OneBot v11 message segments or raw_message."""
    if isinstance(message, list) and message:
        parts: list[str] = []
        for seg in message:
            if not isinstance(seg, dict):
                parts.append(str(seg))
                continue
            seg_type = str(seg.get("type", ""))
            data = seg.get("data") or {}
            if not isinstance(data, dict):
                data = {}

            if seg_type == "text":
                parts.append(str(data.get("text", "")))
            elif seg_type == "at":
                qq = str(data.get("qq", ""))
                name = str(data.get("name", "")).strip()
                parts.append("@全体成员" if qq == "all" else f"@{name or qq}")
            elif seg_type == "image":
                summary = str(data.get("summary", "")).strip()
                parts.append(summary if summary else "[图片]")
            elif seg_type == "face":
                parts.append("[表情]")
            elif seg_type == "reply":
                parts.append("[回复]")
            elif seg_type == "forward":
                parts.append("[合并转发]")
            elif seg_type == "record":
                parts.append("[语音]")
            elif seg_type == "video":
                parts.append("[视频]")
            elif seg_type == "file":
                name = str(data.get("name", "") or data.get("file", "")).strip()
                parts.append(f"[文件:{name}]" if name else "[文件]")
            elif seg_type == "json":
                parts.append("[卡片消息]")
            elif seg_type == "mface":
                summary = str(data.get("summary", "")).strip()
                parts.append(summary if summary else "[商城表情]")
            elif seg_type:
                parts.append(f"[{seg_type}]")

        joined = "".join(parts).strip()
        if joined:
            return joined

    if isinstance(message, str) and message.strip():
        return _unescape_cq(_CQ_TAG_RE.sub(_format_cq_match, message)).strip()

    if isinstance(raw_message, str) and raw_message.strip():
        return _unescape_cq(_CQ_TAG_RE.sub(_format_cq_match, raw_message)).strip()

    return ""


def _to_int_or_none(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def normalize_onebot_message(
    group_id: str | int,
    payload: dict[str, Any],
    *,
    store_raw_json: bool = False,
) -> tuple[MessageRecord | None, bool]:
    """Normalize a raw OneBot v11 group message dict into a MessageRecord.

    Returns ``(record, has_native_seq)``.
    - Native QQ sequence is taken from ``message_seq`` (or ``real_id``).
    - If neither exists, falls back to ``message_id`` and sets ``has_native_seq=False``
      so callers know not to persist ``message_id`` as a durable ``message_seq`` cursor.
    """
    if not isinstance(payload, dict):
        return None, False

    ts = _to_int_or_none(payload.get("time"))
    if ts is None or ts <= 0:
        return None, False

    msg_id = _to_int_or_none(payload.get("message_id"))
    msg_seq = _to_int_or_none(payload.get("message_seq"))
    if msg_seq is None or msg_seq <= 0:
        real_id = _to_int_or_none(payload.get("real_id"))
        if real_id is not None and real_id > 0:
            msg_seq = real_id

    has_native_seq = msg_seq is not None and msg_seq > 0
    if not has_native_seq:
        if msg_id is None:
            return None, False
        seq = msg_id
    else:
        assert msg_seq is not None
        seq = msg_seq

    sender = payload.get("sender")
    if not isinstance(sender, dict):
        sender = {}

    user_id_raw = payload.get("user_id")
    if user_id_raw is None:
        user_id_raw = sender.get("user_id", "")
    user_id = str(user_id_raw) if user_id_raw is not None else ""

    nickname = str(sender.get("nickname", "") or "")
    card = str(sender.get("card", "") or "")
    text = extract_plain_text(
        message=payload.get("message"),
        raw_message=payload.get("raw_message"),
    )

    raw_json: str | None = None
    if store_raw_json:
        try:
            raw_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        except (TypeError, ValueError):
            raw_json = None

    record = MessageRecord(
        group_id=str(group_id),
        seq=seq,
        message_id=msg_id,
        time=ts,
        user_id=user_id,
        nickname=nickname,
        card=card,
        text=text,
        raw_json=raw_json,
    )
    return record, has_native_seq
