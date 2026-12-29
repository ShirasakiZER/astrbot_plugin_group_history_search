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
    return [make_raw_msg(start_seq + i, start_ts + i * step, f"msg-{i}") for i in range(count)]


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

        assert reason in {"reached_want_from", "history_end"}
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

        assert reasons[-1] in {"reached_want_from", "history_end"}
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
        worker_ok = SyncWorker(
            store, OneBotFetcher(bot_transient, max_retries=3, retry_base_delay=0.0), cfg
        )
        job_ok, _ = store.enqueue_job("529", 10_000, 10_540)
        assert asyncio.run(worker_ok.run_next_tick()) in {"reached_want_from", "history_end"}
        assert store.get_job(job_ok.id).state == "done"  # type: ignore[union-attr]

        # Permanent failure after 3 retries leaves coverage untouched
        bot_fail = FakeOneBotClient(msgs, always_fail=True)
        worker_fail = SyncWorker(
            store, OneBotFetcher(bot_fail, max_retries=3, retry_base_delay=0.0), cfg
        )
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

        assert reason in {"reached_want_from", "history_end"}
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

        assert reasons[-1] in {"reached_want_from", "history_end"}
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


def test_worker_cancels_jobs_for_disabled_groups_before_and_after_fetch(tmp_path: Path) -> None:
    """Reproduces Audit 02: persisted jobs for removed groups must not fetch or write."""
    msgs = _build_timeline(10)
    bot = FakeOneBotClient(msgs)
    store = HistoryStore(tmp_path / "test.db")
    try:
        job1, _ = store.enqueue_job("529", 10_000, 10_540)
        cfg_disabled = PluginConfig(enabled_groups=["777"], page_size=10, server_call_delay=0.0)
        worker = SyncWorker(store, OneBotFetcher(bot, retry_base_delay=0.0), cfg_disabled)

        assert asyncio.run(worker.run_next_tick()) == "group_disabled"
        assert bot.calls == []
        assert store.get_job(job1.id).state == "cancelled"  # type: ignore[union-attr]
        assert store.query_messages("529", 0, 20_000)[1] == 0
        assert store.get_coverage("529") == []

        # Mid-flight disable: group removed while fetch_page is awaiting response
        cfg_live = PluginConfig(enabled_groups=["529"], page_size=10, server_call_delay=0.0)

        def _disable_mid_flight() -> None:
            cfg_live.enabled_groups = ["777"]

        bot2 = FakeOneBotClient(msgs, on_history_call=_disable_mid_flight)
        worker2 = SyncWorker(store, OneBotFetcher(bot2, retry_base_delay=0.0), cfg_live)
        job2, _ = store.enqueue_job("529", 10_000, 10_540)
        assert asyncio.run(worker2.run_next_tick()) == "group_disabled"
        assert store.get_job(job2.id).state == "cancelled"  # type: ignore[union-attr]
        assert store.query_messages("529", 0, 20_000)[1] == 0
        assert store.get_coverage("529") == []
    finally:
        store.close()


def test_worker_completes_multi_tick_pagination_without_message_seq(tmp_path: Path) -> None:
    """Reproduces Audit 03: 10 messages without message_seq, page_size=3, tick_max_pages=2."""
    msgs = [
        make_raw_msg(
            100 + i,
            10_000 + i * 60,
            f"noseq-{i}",
            message_id=2000 + i,
            include_seq=False,
        )
        for i in range(10)
    ]
    bot = FakeOneBotClient(msgs)
    store = HistoryStore(tmp_path / "test.db")
    try:
        cfg = PluginConfig(page_size=3, tick_max_pages=2, server_call_delay=0.0)
        worker = SyncWorker(store, OneBotFetcher(bot, retry_base_delay=0.0), cfg)
        job, _ = store.enqueue_job("529", 10_000, 10_540)

        reasons = []
        for _ in range(10):
            r = asyncio.run(worker.run_next_tick())
            if r is None:
                break
            reasons.append(r)

        assert reasons[-1] in {"reached_want_from", "history_end"}
        done_job = store.get_job(job.id)
        assert done_job is not None
        assert done_job.state == "done"
        # Volatile message_id must never be persisted to jobs.cursor_seq
        assert done_job.cursor_seq is None
        assert store.get_coverage("529") == [TimeRange(10_000, 10_540)]
        _, total = store.query_messages("529", 10_000, 10_540, limit=100)
        assert total == 10
    finally:
        store.close()


def test_worker_does_not_mark_coverage_on_unparseable_or_malformed_page(tmp_path: Path) -> None:
    """Reproduces Audit 04: parse failure or malformed response must preserve coverage gap."""
    store = HistoryStore(tmp_path / "test.db")
    cfg = PluginConfig(page_size=10, tick_max_pages=5, server_call_delay=0.0)
    try:
        # 1) Non-empty page where every message fails normalization
        bot_bad_msg = FakeOneBotClient([], raw_response={"messages": [{"broken": True}]})
        worker1 = SyncWorker(store, OneBotFetcher(bot_bad_msg, retry_base_delay=0.0), cfg)
        job1, _ = store.enqueue_job("529", 10_000, 11_000)
        assert asyncio.run(worker1.run_next_tick()) == "parse_failed"
        assert store.get_job(job1.id).state == "failed"  # type: ignore[union-attr]
        assert store.get_coverage("529") == []

        # 2) Malformed top-level response shape
        bot_bad_shape = FakeOneBotClient([], raw_response={"unexpected": 123})
        worker2 = SyncWorker(store, OneBotFetcher(bot_bad_shape, retry_base_delay=0.0), cfg)
        job2, _ = store.enqueue_job("529", 10_000, 11_000)
        assert asyncio.run(worker2.run_next_tick()) == "failed"
        assert store.get_job(job2.id).state == "failed"  # type: ignore[union-attr]
        assert store.get_coverage("529") == []
    finally:
        store.close()


def test_recheck_split_start_second_fetches_all_201_messages(tmp_path: Path) -> None:
    """Recheck 01 (split-start-second): 201 messages where oldest 2 share want_from second."""
    start_ts = 1_700_000_000
    msgs = [
        make_raw_msg(1000, start_ts, "first-at-start"),
        make_raw_msg(1001, start_ts, "second-at-start"),
    ] + [make_raw_msg(1002 + i, start_ts + 1 + i, f"later-{i}") for i in range(199)]
    end_ts = msgs[-1]["time"]

    bot = FakeOneBotClient(msgs)
    store = HistoryStore(tmp_path / "test.db")
    try:
        cfg = PluginConfig(page_size=200, tick_max_pages=20, server_call_delay=0.0)
        worker = SyncWorker(store, OneBotFetcher(bot, retry_base_delay=0.0), cfg)
        job, _ = store.enqueue_job("529", start_ts, end_ts)

        reason = asyncio.run(worker.run_next_tick())
        assert reason in {"reached_want_from", "history_end"}
        assert store.get_job(job.id).state == "done"  # type: ignore[union-attr]
        assert store.get_coverage("529") == [TimeRange(start_ts, end_ts)]
        _, total = store.query_messages("529", start_ts, end_ts, limit=100)
        assert total == 201
    finally:
        store.close()


def test_recheck_inclusive_page_size_one_clamped_and_fetches_all_10(tmp_path: Path) -> None:
    """Recheck 02 (inclusive-size-one): page_size=1 clamped to 2 so all 10 messages are fetched."""
    msgs = _build_timeline(10)
    bot = FakeOneBotClient(msgs)
    store = HistoryStore(tmp_path / "test.db")
    try:
        cfg = PluginConfig(page_size=1, tick_max_pages=20, server_call_delay=0.0)
        assert cfg.page_size == 2
        worker = SyncWorker(store, OneBotFetcher(bot, retry_base_delay=0.0), cfg)
        job, _ = store.enqueue_job("529", 10_000, 10_540)

        reason = asyncio.run(worker.run_next_tick())
        assert reason in {"reached_want_from", "history_end"}
        assert store.get_job(job.id).state == "done"  # type: ignore[union-attr]
        assert store.get_coverage("529") == [TimeRange(10_000, 10_540)]
        _, total = store.query_messages("529", 10_000, 10_540, limit=100)
        assert total == 10
    finally:
        store.close()


def test_recheck_null_mixed_and_error_envelope_preserve_gaps(tmp_path: Path) -> None:
    """Recheck 03 (null-entry, mixed-entries, error-envelope): never mark full coverage."""
    store = HistoryStore(tmp_path / "test.db")
    cfg = PluginConfig(page_size=10, tick_max_pages=5, server_call_delay=0.0)
    try:
        # 1) null-entry: {"messages": [None]}
        bot_null = FakeOneBotClient([], raw_response={"messages": [None]})
        w1 = SyncWorker(store, OneBotFetcher(bot_null, retry_base_delay=0.0), cfg)
        j1, _ = store.enqueue_job("529", 10_000, 11_000)
        assert asyncio.run(w1.run_next_tick()) == "parse_failed"
        assert store.get_job(j1.id).state == "failed"  # type: ignore[union-attr]
        assert store.get_coverage("529") == []

        # 2) mixed-entries: 1 valid + 1 malformed -> valid saved, coverage remains empty
        valid_msg = make_raw_msg(500, 10_500, "valid-msg")
        bot_mixed = FakeOneBotClient([], raw_response={"messages": [valid_msg, {"broken": True}]})
        w2 = SyncWorker(store, OneBotFetcher(bot_mixed, retry_base_delay=0.0), cfg)
        j2, _ = store.enqueue_job("600", 10_000, 11_000)
        assert asyncio.run(w2.run_next_tick()) == "parse_failed"
        assert store.get_job(j2.id).state == "failed"  # type: ignore[union-attr]
        assert store.query_messages("600", 10_000, 11_000)[1] == 1
        assert store.get_coverage("600") == []

        # 3) error-envelope: explicit failed status with empty messages list
        bot_err = FakeOneBotClient(
            [],
            raw_response={"status": "failed", "retcode": 100, "data": {"messages": []}},
        )
        w3 = SyncWorker(store, OneBotFetcher(bot_err, retry_base_delay=0.0), cfg)
        j3, _ = store.enqueue_job("700", 10_000, 11_000)
        assert asyncio.run(w3.run_next_tick()) == "failed"
        assert store.get_job(j3.id).state == "failed"  # type: ignore[union-attr]
        assert store.get_coverage("700") == []
    finally:
        store.close()


def test_recheck_disabled_before_retry_stops_after_single_call(tmp_path: Path) -> None:
    """Recheck 04 (disabled-before-retry): disabling group during attempt 1 prevents retry 2."""
    msgs = _build_timeline(10)
    cfg = PluginConfig(enabled_groups=["529"], page_size=10, server_call_delay=0.0)

    def _disable_on_first_call() -> None:
        cfg.enabled_groups = ["777"]

    bot = FakeOneBotClient(msgs, fail_times=2, on_history_call=_disable_on_first_call)
    store = HistoryStore(tmp_path / "test.db")
    try:
        worker = SyncWorker(store, OneBotFetcher(bot, max_retries=3, retry_base_delay=0.0), cfg)
        job, _ = store.enqueue_job("529", 10_000, 10_540)

        assert asyncio.run(worker.run_next_tick()) == "group_disabled"
        hist_calls = [c for c in bot.calls if c[0] == "get_group_msg_history"]
        assert len(hist_calls) == 1
        assert store.get_job(job.id).state == "cancelled"  # type: ignore[union-attr]
        assert store.query_messages("529", 0, 20_000)[1] == 0
    finally:
        store.close()


def test_auto_warmup_and_periodic_catchup_respect_filter_and_priority(tmp_path: Path) -> None:
    from history_core.models import JOB_PRIORITY_LOW

    store = HistoryStore(tmp_path / "test.db")
    bot = FakeOneBotClient([])
    now_ts = 1_798_500_000
    try:
        cfg = PluginConfig(
            group_filter_mode="whitelist",
            enabled_groups=["529", "777"],
            auto_warmup_days=3,
            auto_sync_interval_hours=6.0,
            server_call_delay=0.0,
        )
        worker = SyncWorker(store, OneBotFetcher(bot, retry_base_delay=0.0), cfg)

        # Disabled group 999 is ignored by warmup
        assert worker.schedule_warmup_if_needed("999", now_ts=now_ts) is None

        # Active enabled group 529 with no coverage gets a 3-day low-priority warmup job
        j_warm = worker.schedule_warmup_if_needed("529", now_ts=now_ts)
        assert j_warm is not None
        assert j_warm.priority == JOB_PRIORITY_LOW
        assert (j_warm.want_from, j_warm.want_to) == (now_ts - 3 * 86400, now_ts)

        # Second call for 529 in same process is a fast no-op
        assert worker.schedule_warmup_if_needed("529", now_ts=now_ts + 10) is None

        # Give group 777 existing coverage ending 2 hours ago, and group 999 (disabled) old coverage
        store.add_coverage("777", now_ts - 86400, now_ts - 7200)
        store.add_coverage("999", now_ts - 86400, now_ts - 7200)

        # Periodic catch-up schedules incremental [latest_end+1, now] for 777 and skips disabled 999
        count = worker.run_periodic_catchup_once(now_ts=now_ts)
        assert count == 1
        jobs_777 = store.list_jobs("777")
        assert len(jobs_777) == 1
        assert jobs_777[0].priority == JOB_PRIORITY_LOW
        assert (jobs_777[0].want_from, jobs_777[0].want_to) == (now_ts - 7200 + 1, now_ts)
        assert store.list_jobs("999") == []
    finally:
        store.close()
