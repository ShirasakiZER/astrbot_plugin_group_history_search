"""Fake OneBot v11 client simulating NeroNet 2.3.3 and edge-case behaviors."""

from __future__ import annotations

from typing import Any


def make_raw_msg(
    seq: int,
    ts: int,
    text: str,
    *,
    user_id: int = 10001,
    nickname: str = "Alice",
    card: str = "",
    message_id: int | None = None,
    include_seq: bool = True,
) -> dict[str, Any]:
    """Create a realistic OneBot v11 group message dict."""
    msg: dict[str, Any] = {
        "time": ts,
        "message_id": message_id if message_id is not None else 1_000_000 + seq,
        "user_id": user_id,
        "sender": {
            "user_id": user_id,
            "nickname": nickname,
            "card": card,
        },
        "raw_message": text,
        "message": [{"type": "text", "data": {"text": text}}],
    }
    if include_seq:
        msg["message_seq"] = seq
        msg["real_id"] = seq
    return msg


class ApiNotAvailable(Exception):
    """Simulates aiocqhttp.exceptions.ApiNotAvailable with an empty message."""


class FakeOneBotClient:
    """In-memory OneBot v11 mock with NeroNet 2.3.3 inclusive-anchor pagination."""

    def __init__(
        self,
        messages: list[dict[str, Any]],
        *,
        app_name: str = "NeroNet",
        app_version: str = "2.3.3",
        descending: bool = False,
        fail_times: int = 0,
        always_fail: bool = False,
        fail_exception: Exception | None = None,
        not_ready: bool = False,
        stall_anchor: bool = False,
        raw_response: Any = None,
        on_history_call: Any = None,
    ) -> None:
        # Store sorted ascending by (time, seq/message_id)
        self._messages = sorted(
            messages,
            key=lambda m: (m.get("time", 0), m.get("message_seq", m.get("message_id", 0))),
        )
        self.app_name = app_name
        self.app_version = app_version
        self.descending = descending
        self.fail_times = fail_times
        self.always_fail = always_fail
        self.fail_exception = fail_exception
        self.not_ready = not_ready
        self.stall_anchor = stall_anchor
        self.raw_response = raw_response
        self.on_history_call = on_history_call
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._history_attempts = 0

    async def call_action(self, action: str, **params: Any) -> dict[str, Any]:
        self.calls.append((action, dict(params)))

        if self.not_ready:
            raise ApiNotAvailable()

        if action == "get_version_info":
            return {
                "app_name": self.app_name,
                "app_version": self.app_version,
            }

        if action != "get_group_msg_history":
            raise ValueError(f"Unsupported action: {action}")

        self._history_attempts += 1
        if callable(self.on_history_call):
            self.on_history_call()
        if self.always_fail or self._history_attempts <= self.fail_times:
            if self.fail_exception is not None:
                raise self.fail_exception
            raise RuntimeError("simulated OneBot RPC error")

        if self.raw_response is not None:
            return self.raw_response

        # NeroNet contract: never pass both message_id and message_seq
        assert not ("message_id" in params and "message_seq" in params)

        count = min(int(params.get("count", 20)), 200)
        anchor_seq = params.get("message_seq")
        anchor_id = params.get("message_id")

        if self.stall_anchor and (anchor_seq is not None or anchor_id is not None):
            # Return the newest page repeatedly to simulate a broken server cursor
            slice_msgs = self._messages[-count:]
        elif anchor_seq is not None:
            # Inclusive anchor: return up to `count` messages with seq <= anchor_seq
            eligible = [m for m in self._messages if m.get("message_seq", 0) <= int(anchor_seq)]
            slice_msgs = eligible[-count:]
        elif anchor_id is not None:
            eligible = [m for m in self._messages if m["message_id"] <= int(anchor_id)]
            slice_msgs = eligible[-count:]
        else:
            slice_msgs = self._messages[-count:]

        if self.descending:
            slice_msgs = list(reversed(slice_msgs))

        return {"messages": slice_msgs}
