"""Unit tests for OneBotFetcher and SyncWorker pagination, budgets, retries, and resume."""

from __future__ import annotations

import asyncio
from pathlib import Path

from history_core.config import PluginConfig
from history_core.fetcher import OneBotFetcher
from history_core.models import TimeRange
from history_core.store import HistoryStore
from history_core.worker import SyncWorker

from .fake_bot import FakeOneBotClient, make_raw_msg


def _build_timeline(count: int, *, start_seq: int = 1000, start_ts: int = 10_000, step: int = 60):
    return [
        make_raw_msg(start_seq + i, start_ts + i * step, f"msg-{i}")
        for i in range(count)
    ]


def test_worker_paginates_inclusive_anchor_and_stops_at_want_from(tmp_path: Path) -> None:
    # 50 messages: ts from 10_000 to 12_940 (step 60)
    # Request only [12_000, 12_940] with page_size=5 -> should NOT backfill down to 10_000!
    msgs = _build_timeline(50)
    bot = FakeOneBotClient(msgs)
    store = HistoryStore(tmp_path / "test.db")
    try:
        cfg = PluginConfig(page_size=5, tick_max_pages=20, server_call_delay=0.0)
        fetcher = OneBotFetcher(bot, retry_base_delay=0.0)
        worker = SyncWorker(store, fetcher, cfg)

        job, _ = store.enqueue_job("529", 12_000, 12_940)
        reason = asyncio.run(worker.run_next_tick())

        assert reason == "reached_want_from"
        done_job = store.get_job(job.id)
        assert done_job is not None and done_job.state == "done"
        assert store.get_coverage("529") == [TimeRange(12_000, 12_940)]

        # Verify all messages in [12_000, 12_940] were captured without duplicates
        rows, total = store.query_messages("529", 12_000, 12_940, limit=100)
        expected_seqs = [m["message_seq"] for m in msgs if 12_000 <= m["time"] <= 12_940]
        assert total == len(expected_seqs)
        assert [r.seq for r in rows] == expected_seqs

        # Verify explicit count=5 and reverseOrder=True were sent
        hist_calls = [p for act, p in bot.calls if act == "get_group_msg_history"]
        assert all(p["count"] == 5 and p["reverseOrder"] is True for p in hist_calls)
        # Should stop well before fetching all 50 messages
        assert len(hist_calls) < 10
    finally:
        store.close()


def test_worker_handles_descending_page_order(tmp_path: Path) -> None:
    msgs = _build_timeline(15)
    bot = FakeOneBotClient(msgs, descending=True)
    store = HistoryStore(tmp_path / "test.db")
    try:
        cfg = PluginConfig(page_size=4, tick_max_pages=20, server_call_delay=0.0)
        worker = SyncWorker(store, OneBotFetcher(bot, retry_base_delay=0.0), cfg)

        store.enqueue_job("529", 10_000, 10_840)
        reason = asyncio.run(worker.run_next_tick())

        assert reason == "reached_want_from"
        rows, total = store.query_messages("529", 10_000, 10_840, limit=100)
        assert total == 15
        assert [r.seq for r in rows] == [m["message_seq"] for m in msgs]
    finally:
        store.close()


def test_worker_yields_on_tick_budget_and_resumes_after_restart(tmp_path: Path) -> None:
    msgs = _build_timeline(25)
    bot = FakeOneBotClient(msgs)
    store = HistoryStore(tmp_path / "test.db")
    try:
        # Each tick fetches at most 2 pages of size 5 (5 + 4 = 9 unique msgs per tick)
        cfg = PluginConfig(page_size=5, tick_max_pages=2, server_call_delay=0.0)
        worker1 = SyncWorker(store, OneBotFetcher(bot, retry_base_delay=0.0), cfg)

        job, _ = store.enqueue_job("529", 10_000, 11_440)
        reason1 = asyncio.run(worker1.run_next_tick())
        assert reason1 == "yield_budget"

        # Coverage must NOT be written before completion!
        assert store.get_coverage("529") == []
        mid_job = store.get_job(job.id)
        assert mid_job is not None
        assert mid_job.state == "queued"
        assert mid_job.cursor_seq is not None

        # Simulate restart with a brand-new worker instance
        worker2 = SyncWorker(store, OneBotFetcher(bot, retry_base_delay=0.0), cfg)
        reasons = []
        for _ in range(10):
            r = asyncio.run(worker2.run_next_tick())
            if r is None:
                break
            reasons.append(r)

        assert reasons[-1] == "reached_want_from"
        assert store.get_coverage("529") == [TimeRange(10_000, 11_440)]
        rows, total = store.query_messages("529", 10_000, 11_440, limit=100)
        assert total == 25
        assert [r.seq for r in rows] == [m["message_seq"] for m in msgs]
    finally:
        store.close()


def test_worker_retries_and_fails_without_polluting_coverage(tmp_path: Path) -> None:
    msgs = _build_timeline(10)
    bot_transient = FakeOneBotClient(msgs, fail_times=2)
    store = HistoryStore(tmp_path / "test.db")
    try:
        cfg = PluginConfig(page_size=20, tick_max_pages=5, server_call_delay=0.0)
        worker_ok = SyncWorker(store, OneBotFetcher(bot_transient, max_retries=3, retry_base_delay=0.0), cfg)
        job_ok, _ = store.enqueue_job("529", 10_000, 10_540)
        assert asyncio.run(worker_ok.run_next_tick()) == "reached_want_from"
        assert store.get_job(job_ok.id).state == "done"  # type: ignore[union-attr]

        # Permanent failure after 3 retries leaves coverage untouched
        bot_fail = FakeOneBotClient(msgs, always_fail=True)
        worker_fail = SyncWorker(store, OneBotFetcher(bot_fail, max_retries=3, retry_base_delay=0.0), cfg)
        job_fail, _ = store.enqueue_job("777", 10_000, 10_540)
        assert asyncio.run(worker_fail.run_next_tick()) == "failed"

        failed_job = store.get_job(job_fail.id)
        assert failed_job is not None
        assert failed_job.state == "failed"
        assert failed_job.error
        assert store.get_coverage("777") == []
    finally:
        store.close()


def test_worker_does_not_stop_early_on_live_captured_overlap(tmp_path: Path) -> None:
    """Reproduces and verifies the fix for angel_eye's 'inserted==0 early stop' hole bug."""
    msgs = _build_timeline(15)
    bot = FakeOneBotClient(msgs)
    store = HistoryStore(tmp_path / "test.db")
    try:
        # Pre-insert the newest 5 messages (simulating live_capture) WITHOUT marking coverage
        from history_core.models import normalize_onebot_message

        pre_records = [normalize_onebot_message("529", m)[0] for m in msgs[-5:]]
        store.insert_messages([r for r in pre_records if r is not None])

        cfg = PluginConfig(page_size=5, tick_max_pages=20, server_call_delay=0.0)
        worker = SyncWorker(store, OneBotFetcher(bot, retry_base_delay=0.0), cfg)

        # Page 1 will have inserted == 0, yet worker must continue back to 10_000!
        store.enqueue_job("529", 10_000, 10_840)
        reason = asyncio.run(worker.run_next_tick())

        assert reason == "reached_want_from"
        assert store.get_coverage("529") == [TimeRange(10_000, 10_840)]
        _, total = store.query_messages("529", 10_000, 10_840, limit=100)
        assert total == 15
    finally:
        store.close()


def test_worker_stops_at_history_end_and_guards_stalled_cursor(tmp_path: Path) -> None:
    # 1) Empty group history -> history_end
    bot_empty = FakeOneBotClient([])
    store = HistoryStore(tmp_path / "test.db")
    try:
        cfg = PluginConfig(page_size=10, tick_max_pages=5, server_call_delay=0.0)
        worker = SyncWorker(store, OneBotFetcher(bot_empty, retry_base_delay=0.0), cfg)
        store.enqueue_job("529", 1000, 2000)
        assert asyncio.run(worker.run_next_tick()) == "history_end"
        assert store.get_coverage("529") == [TimeRange(1000, 2000)]

        # 2) Stalled cursor -> fails without writing fake coverage
        msgs = _build_timeline(10, start_ts=5000)
        bot_stall = FakeOneBotClient(msgs, stall_anchor=True)
        worker_stall = SyncWorker(store, OneBotFetcher(bot_stall, retry_base_delay=0.0), cfg)
        job_s, _ = store.enqueue_job("888", 1000, 6000)
        assert asyncio.run(worker_stall.run_next_tick()) == "cursor_stalled"
        assert store.get_job(job_s.id).state == "failed"  # type: ignore[union-attr]
        assert store.get_coverage("888") == []
    finally:
        store.close()


def test_worker_requeues_when_adapter_not_ready_and_resumes_after_connect(tmp_path: Path) -> None:
    """Reproduces BUG-1: docker kill recovery before aiocqhttp WS connects."""
    msgs = _build_timeline(20)
    bot = FakeOneBotClient(msgs)
    store = HistoryStore(tmp_path / "test.db")
    try:
        cfg = PluginConfig(page_size=5, tick_max_pages=2, server_call_delay=0.0)
        worker1 = SyncWorker(store, OneBotFetcher(bot, retry_base_delay=0.0), cfg)

        # Fetch 2 pages and simulate crash while state='running'
        job, _ = store.enqueue_job("529", 10_000, 11_140)
        claimed = store.claim_next_job(set())
        assert claimed is not None
        assert asyncio.run(worker1.run_job_tick(claimed)) == "yield_budget"
        saved_cursor = store.get_job(job.id).cursor_seq  # type: ignore[union-attr]
        assert saved_cursor is not None

        # Simulate crash recovery: state was 'running' -> recover_running_jobs -> 'queued'
        store._conn.execute("UPDATE jobs SET state = 'running' WHERE id = ?", (job.id,))
        store._conn.commit()
        assert store.recover_running_jobs() == 1

        # Adapter exists in platform_manager but WS is not connected yet (raises ApiNotAvailable())
        bot.not_ready = True
        fetcher2 = OneBotFetcher(bot, retry_base_delay=0.0)
        worker2 = SyncWorker(store, fetcher2, cfg)

        reason = asyncio.run(worker2.run_next_tick())
        assert reason == "client_not_ready"

        requeued = store.get_job(job.id)
        assert requeued is not None
        assert requeued.state == "queued"
        assert requeued.cursor_seq == saved_cursor
        assert store.get_coverage("529") == []

        # Adapter finishes connecting: dialect must NOT be stuck at 'unknown', job must complete
        bot.not_ready = False
        reasons = []
        for _ in range(10):
            r = asyncio.run(worker2.run_next_tick())
            if r is None:
                break
            reasons.append(r)

        assert reasons[-1] == "reached_want_from"
        dialect = asyncio.run(fetcher2.detect_dialect(bot))
        assert dialect.app_name == "NeroNet"
        assert store.get_job(job.id).state == "done"  # type: ignore[union-attr]
        assert store.get_coverage("529") == [TimeRange(10_000, 11_140)]
        _, total = store.query_messages("529", 10_000, 11_140, limit=100)
        assert total == 20
    finally:
        store.close()


def test_worker_records_exception_class_when_error_message_is_empty(tmp_path: Path) -> None:
    msgs = _build_timeline(5)
    bot = FakeOneBotClient(msgs, always_fail=True, fail_exception=ValueError())
    store = HistoryStore(tmp_path / "test.db")
    try:
        cfg = PluginConfig(page_size=10, tick_max_pages=5, server_call_delay=0.0)
        worker = SyncWorker(store, OneBotFetcher(bot, max_retries=2, retry_base_delay=0.0), cfg)
        job, _ = store.enqueue_job("529", 10_000, 10_240)

        assert asyncio.run(worker.run_next_tick()) == "failed"
        failed = store.get_job(job.id)
        assert failed is not None
        assert failed.state == "failed"
        assert failed.error == "ValueError"
        assert store.get_coverage("529") == []
    finally:
        store.close()
