"""OneBot v11 group history fetcher with dialect detection and retries."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from .log import get_logger
from .models import MessageRecord, normalize_onebot_message

logger = get_logger(__name__)

_TRANSIENT_EXC_NAMES = frozenset(
    {
        "ApiNotAvailable",
        "NetworkError",
        "ConnectionError",
        "ConnectionRefusedError",
        "ConnectionResetError",
        "BrokenPipeError",
        "TimeoutError",
        "ClientConnectorError",
        "ClientConnectionError",
        "ServerDisconnectedError",
        "WebSocketException",
    }
)


class OneBotNotReadyError(RuntimeError):
    """Raised when the OneBot adapter/client is not connected or temporarily unavailable."""


class GroupDisabledError(RuntimeError):
    """Raised when a group is disabled by whitelist/blacklist before or during fetch retries."""


def format_exception(exc: BaseException) -> str:
    """Return a non-empty human-readable error string even when str(exc) is blank."""
    name = type(exc).__name__
    detail = str(exc).strip()
    return f"{name}: {detail}" if detail else name


def is_transient_connection_error(exc: BaseException) -> bool:
    """Return True if exc indicates the OneBot client is not yet connected or transiently unreachable."""
    if isinstance(
        exc,
        (OneBotNotReadyError, ConnectionError, TimeoutError, asyncio.TimeoutError, OSError),
    ):
        return True
    return type(exc).__name__ in _TRANSIENT_EXC_NAMES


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
    parse_errors: int = 0


def _check_error_envelope(resp: Any) -> None:
    """Reject explicit OneBot failure envelopes before unwrapping data."""
    if not isinstance(resp, dict):
        return
    status = resp.get("status")
    if status is not None and str(status).strip().lower() in {"failed", "error"}:
        detail = resp.get("wording") or resp.get("msg") or resp.get("message") or ""
        raise RuntimeError(
            f"OneBot action failed: status={status} retcode={resp.get('retcode')} {detail}".strip()
        )
    retcode = resp.get("retcode")
    if isinstance(retcode, int) and not isinstance(retcode, bool) and retcode != 0:
        detail = resp.get("wording") or resp.get("msg") or resp.get("message") or ""
        raise RuntimeError(f"OneBot action failed: retcode={retcode} {detail}".strip())


def _unwrap_action_response(resp: Any) -> Any:
    """Handle both aiocqhttp (already-unwrapped data) and raw OneBot envelope dicts."""
    _check_error_envelope(resp)
    if isinstance(resp, dict) and "data" in resp and "messages" not in resp:
        return resp["data"]
    return resp


def _extract_messages_list(resp: Any) -> list[Any]:
    payload = _unwrap_action_response(resp)
    if isinstance(payload, dict) and isinstance(payload.get("messages"), list):
        return list(payload["messages"])
    if isinstance(payload, list):
        return list(payload)
    raise ValueError(f"unexpected get_group_msg_history response shape: {type(payload).__name__}")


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
        """Detect OneBot backend dialect via get_version_info (cached per client instance).

        If the client is not yet connected (e.g. ``ApiNotAvailable`` during AstrBot startup),
        raises ``OneBotNotReadyError`` without caching ``app_name='unknown'``.
        """
        bot = client if client is not None else self._resolve_client()
        if bot is None:
            raise OneBotNotReadyError("OneBot client is not available")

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
            if is_transient_connection_error(exc):
                raise OneBotNotReadyError(format_exception(exc)) from exc
            logger.debug(
                "get_version_info failed; using default OneBot dialect: %s",
                format_exception(exc),
            )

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
        should_continue: Callable[[], bool] | None = None,
    ) -> FetchPageResult:
        """Fetch one page of group message history with retry and exponential backoff."""
        if should_continue is not None and not should_continue():
            raise GroupDisabledError("group disabled before fetch")

        bot = self._resolve_client()
        if bot is None:
            raise OneBotNotReadyError("OneBot client is not available")

        dialect = await self.detect_dialect(bot)
        # Inclusive-anchor pagination needs at least 2 items per page to advance backward.
        effective_count = max(2, min(int(count), dialect.max_count))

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
            if should_continue is not None and not should_continue():
                raise GroupDisabledError("group disabled before fetch attempt")
            try:
                raw_resp = await bot.call_action("get_group_msg_history", **params)
                last_err = None
                break
            except Exception as exc:
                last_err = exc
                if attempt + 1 < self.max_retries:
                    if should_continue is not None and not should_continue():
                        raise GroupDisabledError("group disabled before retry") from exc
                    delay = self.retry_base_delay * (2**attempt)
                    logger.warning(
                        "GroupHistory[fetch]: group=%s anchor=%s attempt=%d/%d failed: %s",
                        group_id,
                        anchor,
                        attempt + 1,
                        self.max_retries,
                        format_exception(exc),
                    )
                    if delay > 0:
                        await asyncio.sleep(delay)

        if last_err is not None:
            if is_transient_connection_error(last_err):
                raise OneBotNotReadyError(format_exception(last_err)) from last_err
            raise last_err

        raw_messages = _extract_messages_list(raw_resp)
        records: list[MessageRecord] = []
        native_seq_count = 0
        parse_errors = 0

        for item in raw_messages:
            if not isinstance(item, dict):
                parse_errors += 1
                continue
            rec, is_native = normalize_onebot_message(
                group_id,
                item,
                store_raw_json=self.store_raw_json,
            )
            if rec is None:
                parse_errors += 1
                continue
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
                parse_errors=parse_errors,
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
            parse_errors=parse_errors,
        )


def make_client_provider(getter: Callable[[], Any]) -> Callable[[], Any]:
    """Identity helper for typed client providers."""
    return getter
