"""Core modules for astrbot_plugin_group_history_search."""

from .config import PluginConfig
from .fetcher import FetchPageResult, OneBotDialect, OneBotFetcher
from .models import MessageRecord, QueryResult, SyncJob, TimeRange
from .query import QueryService, format_timestamp, parse_time_range
from .store import HistoryStore
from .worker import SyncWorker

__all__ = [
    "FetchPageResult",
    "HistoryStore",
    "MessageRecord",
    "OneBotDialect",
    "OneBotFetcher",
    "PluginConfig",
    "QueryResult",
    "QueryService",
    "SyncJob",
    "SyncWorker",
    "TimeRange",
    "format_timestamp",
    "parse_time_range",
]
