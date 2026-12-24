"""Lightweight logger bridge allowing host (AstrBot) logger injection without hard dependency."""

from __future__ import annotations

import logging
from typing import Any

_host_logger: Any = None


def set_host_logger(ext_logger: Any) -> None:
    """Register the host application's logger (e.g. astrbot.api.logger)."""
    global _host_logger
    _host_logger = ext_logger


class _LoggerProxy:
    """Forwards standard printf-style log calls to the host logger when registered."""

    def __init__(self, name: str) -> None:
        self._fallback = logging.getLogger(name)

    def _emit(self, level: str, msg: str, *args: Any, **kwargs: Any) -> None:
        target = _host_logger
        if target is not None:
            fn = getattr(target, level, None)
            if callable(fn):
                formatted = msg % args if args else msg
                try:
                    fn(formatted)
                    return
                except Exception:
                    pass
        getattr(self._fallback, level)(msg, *args, **kwargs)

    def debug(self, msg: str, *args: Any, **kwargs: Any) -> None:
        self._emit("debug", msg, *args, **kwargs)

    def info(self, msg: str, *args: Any, **kwargs: Any) -> None:
        self._emit("info", msg, *args, **kwargs)

    def warning(self, msg: str, *args: Any, **kwargs: Any) -> None:
        self._emit("warning", msg, *args, **kwargs)

    def error(self, msg: str, *args: Any, **kwargs: Any) -> None:
        self._emit("error", msg, *args, **kwargs)

    def exception(self, msg: str, *args: Any, **kwargs: Any) -> None:
        self._emit("exception", msg, *args, **kwargs)


def get_logger(name: str) -> _LoggerProxy:
    """Return a logger proxy that uses the host logger when available."""
    return _LoggerProxy(name)
