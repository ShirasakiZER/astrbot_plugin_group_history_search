"""OneBot v11 group history fetcher with dialect detection and retries."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from .models import MessageRecord, normalize_onebot_message

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class OneBotDialect:
    """Detected OneBot v11 backend capabilities."""

    app_name: str = "unknown"
    app_version: str = ""
    supports_seq: bool = True
    max_count: int = 200


@dataclass(slots=True)
class FetchPageResult:
    """Normalized result of a single get_group_msg_history call."""

    records: list[MessageRecord]
    raw_count: int
    min_time: int | None
    max_time: int | None
    oldest_seq: int | None
    oldest_message_id: int | None
    has_native_seq: bool


def _unwrap_action_response(resp: Any) -> Any:
    """Handle both aiocqhttp (already-unwrapped data) and raw OneBot envelope dicts."""
    if isinstance(resp, dict) and "data" in resp and "messages" not in resp:
        return resp["data"]
    return resp


def _extract_messages_list(resp: Any) -> list[dict[str, Any]]:
    payload = _unwrap_action_response(resp)
    if isinstance(payload, dict):
        msgs = payload.get("messages")
        if isinstance(msgs, list):
            return [m for m in msgs if isinstance(m, dict)]
    if isinstance(payload, list):
        return [m for m in payload if isinstance(m, dict)]
    return []


class OneBotFetcher:
    """Wrapper around OneBot v11 `get_group_msg_history` with retries and dialect detection."""

    def __init__(
        self,
        client_or_provider: Any,
        *,
        max_retries: int = 3,
        retry_base_delay: float = 0.5,
        store_raw_json: bool = False,
    ) -> None:
        self._client_or_provider = client_or_provider
        self.max_retries = max(1, int(max_retries))
        self.retry_base_delay = max(0.0, float(retry_base_delay))
        self.store_raw_json = bool(store_raw_json)
        self._dialect_cache: dict[int, OneBotDialect] = {}

    def _resolve_client(self) -> Any:
        if callable(self._client_or_provider):
            return self._client_or_provider()
        return self._client_or_provider

    def has_client(self) -> bool:
        """Return True if an active OneBot client is currently available."""
        return self._resolve_client() is not None

    async def detect_dialect(self, client: Any | None = None) -> OneBotDialect:
        """Detect OneBot backend dialect via get_version_info (cached per client instance)."""
        bot = client if client is not None else self._resolve_client()
        if bot is None:
            return OneBotDialect()

        key = id(bot)
        if key in self._dialect_cache:
            return self._dialect_cache[key]

        dialect = OneBotDialect()
        try:
            raw = await bot.call_action("get_version_info")
            info = _unwrap_action_response(raw)
            if isinstance(info, dict):
                dialect.app_name = str(info.get("app_name", "unknown") or "unknown")
                dialect.app_version = str(info.get("app_version", "") or "")
        except Exception as exc:
            logger.debug("get_version_info failed; using default OneBot dialect: %s", exc)

        self._dialect_cache[key] = dialect
        logger.info(
            "GroupHistory[dialect]: app=%s version=%s supports_seq=%s",
            dialect.app_name,
            dialect.app_version,
            dialect.supports_seq,
        )
        return dialect

    async def fetch_page(
        self,
        group_id: str | int,
        *,
        anchor: int | None = None,
        count: int = 200,
        use_message_id: bool = False,
    ) -> FetchPageResult:
        """Fetch one page of group message history with retry and exponential backoff."""
        bot = self._resolve_client()
        if bot is None:
            raise RuntimeError("OneBot client is not available")

        dialect = await self.detect_dialect(bot)
        effective_count = max(1, min(int(count), dialect.max_count))

        params: dict[str, Any] = {
            "group_id": int(group_id),
            "count": effective_count,
            "reverseOrder": True,
        }
        if anchor is not None and anchor > 0:
            # Never send both message_id and message_seq: NeroNet prioritizes message_id when both exist.
            if use_message_id or not dialect.supports_seq:
                params["message_id"] = int(anchor)
            else:
                params["message_seq"] = int(anchor)

        last_err: Exception | None = None
        raw_resp: Any = None
        for attempt in range(self.max_retries):
            try:
                raw_resp = await bot.call_action("get_group_msg_history", **params)
                last_err = None
                break
            except Exception as exc:
                last_err = exc
                if attempt + 1 < self.max_retries:
                    delay = self.retry_base_delay * (2**attempt)
                    logger.warning(
                        "GroupHistory[fetch]: group=%s anchor=%s attempt=%d/%d failed: %s",
                        group_id,
                        anchor,
                        attempt + 1,
                        self.max_retries,
                        exc,
                    )
                    if delay > 0:
                        await asyncio.sleep(delay)

        if last_err is not None:
            raise last_err

        raw_messages = _extract_messages_list(raw_resp)
        records: list[MessageRecord] = []
        native_seq_count = 0

        for item in raw_messages:
            rec, is_native = normalize_onebot_message(
                group_id,
                item,
                store_raw_json=self.store_raw_json,
            )
            if rec is not None:
                records.append(rec)
                if is_native:
                    native_seq_count += 1

        has_native_seq = bool(records) and native_seq_count == len(records)
        if records and native_seq_count == 0:
            dialect.supports_seq = False

        if not records:
            return FetchPageResult(
                records=[],
                raw_count=len(raw_messages),
                min_time=None,
                max_time=None,
                oldest_seq=None,
                oldest_message_id=None,
                has_native_seq=dialect.supports_seq,
            )

        # Determine oldest message by (time, seq) rather than assuming index 0 is oldest.
        oldest = min(records, key=lambda r: (r.time, r.seq))
        newest_time = max(r.time for r in records)

        return FetchPageResult(
            records=records,
            raw_count=len(raw_messages),
            min_time=oldest.time,
            max_time=newest_time,
            oldest_seq=oldest.seq if has_native_seq else None,
            oldest_message_id=oldest.message_id,
            has_native_seq=has_native_seq,
        )


def make_client_provider(getter: Callable[[], Any]) -> Callable[[], Any]:
    """Identity helper for typed client providers."""
    return getter
