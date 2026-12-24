"""Logger wrapper using astrbot.api.logger with a no-op fallback for offline tests."""

from __future__ import annotations

from typing import Any

try:
    from astrbot.api import logger as _astrbot_logger
except ImportError:
    _astrbot_logger = None

_host_logger: Any = _astrbot_logger


class _NoopLogger:
    """Minimal no-op logger used only when running offline unit tests outside AstrBot."""

    def debug(self, msg: str, *args: Any, **kwargs: Any) -> None:
        return None

    def info(self, msg: str, *args: Any, **kwargs: Any) -> None:
        return None

    def warning(self, msg: str, *args: Any, **kwargs: Any) -> None:
        return None

    def error(self, msg: str, *args: Any, **kwargs: Any) -> None:
        return None

    def exception(self, msg: str, *args: Any, **kwargs: Any) -> None:
        return None


_NOOP_LOGGER = _NoopLogger()


def set_host_logger(ext_logger: Any) -> None:
    """Register the host application's logger (from astrbot.api import logger)."""
    global _host_logger
    _host_logger = ext_logger


class _LoggerProxy:
    """Forwards printf-style log calls to astrbot.api.logger (or no-op in offline tests)."""

    def _emit(self, level: str, msg: str, *args: Any, **kwargs: Any) -> None:
        target = _host_logger if _host_logger is not None else _NOOP_LOGGER
        fn = getattr(target, level, None)
        if callable(fn):
            formatted = msg % args if args else msg
            fn(formatted)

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


def get_logger(name: str = "") -> _LoggerProxy:
    """Return a logger proxy backed by astrbot.api.logger."""
    _ = name
    return _LoggerProxy()
