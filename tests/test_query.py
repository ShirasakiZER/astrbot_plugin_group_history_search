"""Unit tests for time parsing, QueryService gap detection, and output formatting."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from history_core.config import PluginConfig
from history_core.fetcher import OneBotFetcher
from history_core.models import MessageRecord, TimeRange
from history_core.query import QueryService, parse_time_range
from history_core.store import HistoryStore
from history_core.worker import SyncWorker

from .fake_bot import FakeOneBotClient, make_raw_msg


def test_parse_time_range_iso_and_relative() -> None:
    now_ts = 1_798_078_977  # 2026-12-24 10:22:57 +08:00
    s1, e1 = parse_time_range(None, None, default_days=7, tz_name="Asia/Shanghai", now_ts=now_ts)
    assert e1 == now_ts
    assert s1 == now_ts - 7 * 86400

    s2, e2 = parse_time_range("24h", None, tz_name="Asia/Shanghai", now_ts=now_ts)
    assert e2 - s2 == 86400

    s3, e3 = parse_time_range("2026-12-23", "2026-12-24", tz_name="Asia/Shanghai", now_ts=now_ts)
    assert s3 < e3
    assert (e3 - s3) == 2 * 86400 - 1

    with pytest.raises(ValueError):
        parse_time_range("2026-12-25", "2026-12-23", tz_name="Asia/Shanghai", now_ts=now_ts)


def test_query_returns_partial_and_enqueues_missing_ranges(tmp_path: Path) -> None:
    store = HistoryStore(tmp_path / "test.db")
    base = 1_700_000_000
    try:
        store.insert_messages(
            [
                MessageRecord(
                    group_id="529",
                    seq=1,
                    message_id=1,
                    time=base + 1000,
                    user_id="1001",
                    nickname="Alice",
                    card="群主",
                    text="周末去爬山吗",
                )
            ]
        )
        store.add_coverage("529", base + 900, base + 1200)

        cfg = PluginConfig(query_wait_seconds=0.0, on_query_sync=True)
        service = QueryService(store, cfg, worker=None)

        result = asyncio.run(
            service.search(
                "529",
                query="爬山",
                start=str(base + 900),
                end=str(base + 2000),
                now_ts=base + 2000,
            )
        )

        assert result.coverage_status == "partial"
        assert result.missing_ranges == [TimeRange(base + 1201, base + 2000)]
        assert result.queued is True
        assert result.total_matched == 1

        formatted = service.format_result(result)
        assert "coverage: partial | queued: true" in formatted
        assert "群主(1001): 周末去爬山吗" in formatted
        assert "当前结果不完整" in formatted

        jobs = store.list_jobs("529")
        assert len(jobs) == 1
        assert (jobs[0].want_from, jobs[0].want_to) == (base + 1201, base + 2000)
    finally:
        store.close()


def test_query_short_wait_completes_small_gap_and_returns_full(tmp_path: Path) -> None:
    msgs = [
        make_raw_msg(100 + i, 1_700_000_000 + i * 60, f"讨论版本发布 {i}")
        for i in range(10)
    ]
    bot = FakeOneBotClient(msgs)
    store = HistoryStore(tmp_path / "test.db")
    cfg = PluginConfig(page_size=20, server_call_delay=0.0, query_wait_seconds=2.0)
    worker = SyncWorker(store, OneBotFetcher(bot, retry_base_delay=0.0), cfg)
    service = QueryService(store, cfg, worker=worker)

    async def _run() -> None:
        worker.start()
        try:
            res = await service.search(
                "529",
                query="版本发布",
                start=str(1_700_000_000),
                end=str(1_700_000_540),
                now_ts=1_700_000_540,
            )
            assert res.coverage_status == "full"
            assert res.missing_ranges == []
            assert res.total_matched == 10
            assert res.queued is False
        finally:
            await worker.stop()

    try:
        asyncio.run(_run())
    finally:
        store.close()
