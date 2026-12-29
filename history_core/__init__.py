"""Core modules for astrbot_plugin_group_history_search."""

from .config import PluginConfig
from .fetcher import (
    FetchPageResult,
    GroupDisabledError,
    OneBotDialect,
    OneBotFetcher,
    OneBotNotReadyError,
)
from .log import set_host_logger
from .models import (
    JOB_PRIORITY_HIGH,
    JOB_PRIORITY_LOW,
    MessageRecord,
    QueryResult,
    SyncJob,
    TimeRange,
)
from .query import QueryService, format_timestamp, parse_time_range
from .store import HistoryStore
from .worker import SyncWorker

__all__ = [
    "FetchPageResult",
    "GroupDisabledError",
    "HistoryStore",
    "JOB_PRIORITY_HIGH",
    "JOB_PRIORITY_LOW",
    "MessageRecord",
    "OneBotDialect",
    "OneBotFetcher",
    "OneBotNotReadyError",
    "PluginConfig",
    "QueryResult",
    "QueryService",
    "SyncJob",
    "SyncWorker",
    "TimeRange",
    "format_timestamp",
    "parse_time_range",
    "set_host_logger",
]
