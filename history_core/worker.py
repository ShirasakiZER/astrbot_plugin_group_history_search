"""Resumable, budgeted, single-flight background backfill worker."""

from __future__ import annotations

import asyncio
import contextlib
import time

from .config import PluginConfig
from .fetcher import GroupDisabledError, OneBotFetcher, OneBotNotReadyError, format_exception
from .log import get_logger
from .models import JOB_PRIORITY_LOW, SyncJob
from .store import HistoryStore

logger = get_logger(__name__)


class SyncWorker:
    """Background asyncio worker that consumes persistent backfill jobs from HistoryStore."""

    def __init__(
        self,
        store: HistoryStore,
        fetcher: OneBotFetcher,
        config: PluginConfig,
        *,
        periodic_startup_delay: float = 15.0,
    ) -> None:
        self.store = store
        self.fetcher = fetcher
        self.config = config
        self.periodic_startup_delay = max(0.0, float(periodic_startup_delay))

        self._wakeup = asyncio.Event()
        self._stop_event = asyncio.Event()
        self._loop_task: asyncio.Task[None] | None = None
        self._periodic_task: asyncio.Task[None] | None = None
        self._active_tasks: set[asyncio.Task[None]] = set()
        self._busy_groups: set[str] = set()
        self._group_locks: dict[str, asyncio.Lock] = {}
        self._job_events: dict[int, asyncio.Event] = {}
        self._semaphore = asyncio.Semaphore(max(1, config.max_concurrent_groups))
        self._not_ready_backoff: float = 0.0
        self._retry_after: float = 0.0
        # In-memory cursor fallback for backends lacking native message_seq (never persisted to SQLite).
        self._ephemeral_cursors: dict[int, int] = {}
        # Tracks groups already evaluated for one-shot cold-start warmup in this process.
        self._warmup_checked: set[str] = set()

    def _get_group_lock(self, group_id: str) -> asyncio.Lock:
        lock = self._group_locks.get(group_id)
        if lock is None:
            lock = asyncio.Lock()
            self._group_locks[group_id] = lock
        return lock

    def start(self) -> None:
        """Start the background dispatcher and optional periodic catch-up loop."""
        self._stop_event.clear()
        if self._loop_task is None or self._loop_task.done():
            self._loop_task = asyncio.create_task(
                self._dispatch_loop(), name="group_history_worker"
            )
            self._wakeup.set()

        need_periodic = self.config.auto_sync_interval_hours > 0 or (
            self.config.auto_warmup_days > 0
            and self.config.group_filter_mode == "whitelist"
            and bool(self.config.enabled_groups)
        )
        if need_periodic and (self._periodic_task is None or self._periodic_task.done()):
            self._periodic_task = asyncio.create_task(
                self._periodic_loop(),
                name="group_history_periodic",
            )

    async def stop(self) -> None:
        """Gracefully stop the dispatcher, periodic loop, and any in-flight job tasks."""
        self._stop_event.set()
        self._wakeup.set()
        if self._periodic_task is not None:
            self._periodic_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._periodic_task
            self._periodic_task = None

        if self._loop_task is not None:
            self._loop_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._loop_task
            self._loop_task = None

        if self._active_tasks:
            for task in list(self._active_tasks):
                task.cancel()
            await asyncio.gather(*self._active_tasks, return_exceptions=True)
            self._active_tasks.clear()

    def schedule_warmup_if_needed(
        self,
        group_id: str | int,
        *,
        now_ts: int | None = None,
    ) -> SyncJob | None:
        """Enqueue a low-priority cold-start warmup job when an enabled active group has no coverage."""
        if self.config.auto_warmup_days <= 0:
            return None
        gid = str(group_id).strip()
        if not gid or gid in self._warmup_checked or not self.config.is_group_enabled(gid):
            return None

        self._warmup_checked.add(gid)
        if self.store.get_latest_coverage_end(gid) is not None:
            return None

        now_val = int(now_ts if now_ts is not None else time.time())
        want_from = max(0, now_val - self.config.auto_warmup_days * 86400)
        job, created = self.store.enqueue_job(
            gid,
            want_from,
            now_val,
            now_ts=now_val,
            priority=JOB_PRIORITY_LOW,
        )
        if created:
            self.notify()
            logger.info(
                "GroupHistory[warmup]: group=%s job=%d days=%d window=(%d,%d)",
                gid,
                job.id,
                self.config.auto_warmup_days,
                want_from,
                now_val,
            )
        return job

    def run_periodic_catchup_once(self, *, now_ts: int | None = None) -> int:
        """Enqueue low-priority warmup or incremental catch-up jobs for known enabled groups."""
        if self.config.auto_sync_interval_hours <= 0 and self.config.auto_warmup_days <= 0:
            return 0

        now_val = int(now_ts if now_ts is not None else time.time())
        candidates: set[str] = set(self.store.list_known_groups())
        # Only proactively scan explicitly listed whitelist groups; never blind-scan unknown groups.
        if self.config.group_filter_mode == "whitelist" and self.config.enabled_groups:
            candidates.update(self.config.enabled_groups)

        enqueued = 0
        for gid in sorted(candidates):
            if not self.config.is_group_enabled(gid):
                continue

            latest_end = self.store.get_latest_coverage_end(gid)
            if latest_end is None:
                if self.config.auto_warmup_days <= 0:
                    continue
                self._warmup_checked.add(gid)
                want_from = max(0, now_val - self.config.auto_warmup_days * 86400)
                _, created = self.store.enqueue_job(
                    gid,
                    want_from,
                    now_val,
                    now_ts=now_val,
                    priority=JOB_PRIORITY_LOW,
                )
                if created:
                    enqueued += 1
                continue

            if self.config.auto_sync_interval_hours <= 0:
                continue

            # Skip negligible trailing gaps (< 60s) to avoid unnecessary OneBot polling.
            if now_val - latest_end < 60:
                continue

            max_lookback = max(self.config.auto_warmup_days, 7) * 86400
            want_from = max(latest_end + 1, now_val - max_lookback)
            if want_from > now_val:
                continue

            _, created = self.store.enqueue_job(
                gid,
                want_from,
                now_val,
                now_ts=now_val,
                priority=JOB_PRIORITY_LOW,
            )
            if created:
                enqueued += 1

        if enqueued > 0:
            self.notify()
            logger.info("GroupHistory[periodic]: enqueued %d catch-up/warmup job(s)", enqueued)
        return enqueued

    async def _periodic_loop(self) -> None:
        if self.periodic_startup_delay > 0:
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.periodic_startup_delay)
            if self._stop_event.is_set():
                return

        while not self._stop_event.is_set():
            try:
                self.run_periodic_catchup_once()
            except Exception as exc:
                logger.warning(
                    "GroupHistory[periodic]: catch-up check failed: %s",
                    format_exception(exc),
                )

            if self.config.auto_sync_interval_hours <= 0:
                # One-shot startup warmup for explicit whitelist completed; no recurring loop needed.
                return

            sleep_sec = max(60.0, self.config.auto_sync_interval_hours * 3600.0)
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=sleep_sec)

    def notify(self) -> None:
        """Wake the dispatcher loop when new jobs are enqueued."""
        self._wakeup.set()

    async def wait_for_job(self, job_id: int, timeout: float) -> SyncJob | None:
        """Wait briefly for a job to finish or complete at least one tick."""
        if timeout <= 0:
            return self.store.get_job(job_id)

        current = self.store.get_job(job_id)
        if current is None or current.state in {"done", "failed"}:
            return current

        ev = self._job_events.setdefault(job_id, asyncio.Event())
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(ev.wait(), timeout=timeout)
        return self.store.get_job(job_id)

    def _signal_job_progress(self, job_id: int) -> None:
        ev = self._job_events.get(job_id)
        if ev is not None:
            ev.set()

    async def _dispatch_loop(self) -> None:
        while not self._stop_event.is_set():
            if not self.fetcher.has_client():
                self._wakeup.clear()
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self._wakeup.wait(), timeout=2.0)
                continue

            now_mono = time.monotonic()
            if self._retry_after > now_mono:
                wait_sec = min(self._retry_after - now_mono, 2.0)
                self._wakeup.clear()
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self._wakeup.wait(), timeout=wait_sec)
                continue

            dispatched_any = False
            while len(self._busy_groups) < self.config.max_concurrent_groups:
                job = self.store.claim_next_job(self._busy_groups)
                if job is None:
                    break
                dispatched_any = True
                self._busy_groups.add(job.group_id)
                task = asyncio.create_task(
                    self._run_claimed_job(job),
                    name=f"group_history_job_{job.id}",
                )
                self._active_tasks.add(task)
                task.add_done_callback(self._active_tasks.discard)

            if dispatched_any:
                await asyncio.sleep(0)
                continue

            self._wakeup.clear()
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._wakeup.wait(), timeout=1.0)

    async def _run_claimed_job(self, job: SyncJob) -> None:
        try:
            async with self._semaphore, self._get_group_lock(job.group_id):
                await self.run_job_tick(job)
        except asyncio.CancelledError:
            # Leave job recoverable on shutdown; cursor_seq was already persisted per page.
            cur_job = self.store.get_job(job.id)
            self.store.requeue_job(
                job.id,
                cur_job.cursor_seq if cur_job is not None else job.cursor_seq,
            )
            raise
        except Exception as exc:
            err_text = format_exception(exc)
            logger.exception(
                "GroupHistory[worker]: unexpected error on job=%d: %s", job.id, err_text
            )
            self.store.fail_job(job.id, f"unexpected worker error: {err_text}")
        finally:
            self._busy_groups.discard(job.group_id)
            self._signal_job_progress(job.id)
            self._wakeup.set()

    async def run_next_tick(self) -> str | None:
        """Synchronously claim and run one tick for the next queued job (useful for tests)."""
        job = self.store.claim_next_job(self._busy_groups)
        if job is None:
            return None
        self._busy_groups.add(job.group_id)
        try:
            async with self._get_group_lock(job.group_id):
                return await self.run_job_tick(job)
        finally:
            self._busy_groups.discard(job.group_id)
            self._signal_job_progress(job.id)

    async def run_job_tick(self, job: SyncJob) -> str:
        """Execute up to one tick budget of pagination for a claimed job.

        Returns a stop reason string:
        - ``reached_want_from``
        - ``hit_coverage``
        - ``history_end``
        - ``yield_budget``
        - ``group_disabled``
        - ``client_not_ready``
        - ``parse_failed``
        - ``cursor_stalled``
        - ``failed``
        """
        if not self.config.is_group_enabled(job.group_id):
            self._ephemeral_cursors.pop(job.id, None)
            self.store.cancel_job(job.id, "group disabled by enabled_groups")
            logger.info(
                "GroupHistory[tick]: group=%s job=%d stop_reason=group_disabled",
                job.group_id,
                job.id,
            )
            return "group_disabled"

        tick_start = time.monotonic()
        pages_fetched = 0
        # Durable cursor_seq is restored from DB; fallback message_id stays in process memory only.
        if job.cursor_seq and job.cursor_seq > 0:
            anchor: int | None = job.cursor_seq
            use_message_id = False
            last_persisted_cursor: int | None = anchor
        elif job.id in self._ephemeral_cursors:
            anchor = self._ephemeral_cursors[job.id]
            use_message_id = True
            last_persisted_cursor = None
        else:
            anchor = None
            use_message_id = False
            last_persisted_cursor = None

        while True:
            if not self.config.is_group_enabled(job.group_id):
                self._ephemeral_cursors.pop(job.id, None)
                self.store.cancel_job(job.id, "group disabled by enabled_groups")
                logger.info(
                    "GroupHistory[tick]: group=%s job=%d stop_reason=group_disabled",
                    job.group_id,
                    job.id,
                )
                return "group_disabled"

            if self._stop_event.is_set():
                self.store.requeue_job(job.id, last_persisted_cursor)
                return "yield_budget"

            elapsed = time.monotonic() - tick_start
            if pages_fetched >= self.config.tick_max_pages or (
                pages_fetched > 0 and elapsed >= self.config.tick_max_seconds
            ):
                if use_message_id and anchor is not None:
                    self._ephemeral_cursors[job.id] = anchor
                self.store.requeue_job(job.id, last_persisted_cursor)
                logger.info(
                    "GroupHistory[tick]: group=%s job=%d pages=%d cursor=%s stop_reason=yield_budget",
                    job.group_id,
                    job.id,
                    pages_fetched,
                    last_persisted_cursor if not use_message_id else anchor,
                )
                return "yield_budget"

            try:
                page = await self.fetcher.fetch_page(
                    job.group_id,
                    anchor=anchor,
                    count=self.config.page_size,
                    use_message_id=use_message_id,
                    should_continue=lambda: self.config.is_group_enabled(job.group_id),
                )
            except GroupDisabledError:
                self._ephemeral_cursors.pop(job.id, None)
                self.store.cancel_job(job.id, "group disabled by group filter")
                logger.info(
                    "GroupHistory[tick]: group=%s job=%d stop_reason=group_disabled",
                    job.group_id,
                    job.id,
                )
                return "group_disabled"
            except OneBotNotReadyError as exc:
                err_text = format_exception(exc)
                self._not_ready_backoff = (
                    2.0
                    if self._not_ready_backoff <= 0
                    else min(self._not_ready_backoff * 2.0, 15.0)
                )
                self._retry_after = time.monotonic() + self._not_ready_backoff
                if use_message_id and anchor is not None:
                    self._ephemeral_cursors[job.id] = anchor
                self.store.requeue_job(job.id, last_persisted_cursor)
                logger.info(
                    "GroupHistory[tick]: group=%s job=%d cursor=%s stop_reason=client_not_ready err=%s (retry in %.1fs)",
                    job.group_id,
                    job.id,
                    last_persisted_cursor,
                    err_text,
                    self._not_ready_backoff,
                )
                return "client_not_ready"
            except Exception as exc:
                err_text = format_exception(exc)
                self._ephemeral_cursors.pop(job.id, None)
                logger.warning(
                    "GroupHistory[tick]: group=%s job=%d cursor=%s stop_reason=failed err=%s",
                    job.group_id,
                    job.id,
                    last_persisted_cursor,
                    err_text,
                )
                self.store.fail_job(job.id, err_text)
                return "failed"

            # Re-verify group authorization after awaiting network I/O before any DB write.
            if not self.config.is_group_enabled(job.group_id):
                self._ephemeral_cursors.pop(job.id, None)
                self.store.cancel_job(job.id, "group disabled by enabled_groups")
                logger.info(
                    "GroupHistory[tick]: group=%s job=%d stop_reason=group_disabled",
                    job.group_id,
                    job.id,
                )
                return "group_disabled"

            # Adapter responded normally; reset connection backoff.
            self._not_ready_backoff = 0.0
            self._retry_after = 0.0
            pages_fetched += 1

            # Legitimate empty page: reached the beginning of group history.
            if page.raw_count == 0:
                self._ephemeral_cursors.pop(job.id, None)
                self.store.complete_job_with_coverage(
                    job.id,
                    job.group_id,
                    job.want_from,
                    job.want_to,
                )
                logger.info(
                    "GroupHistory[tick]: group=%s job=%d page=%d cursor=%s inserted=0 stop_reason=history_end",
                    job.group_id,
                    job.id,
                    pages_fetched,
                    last_persisted_cursor,
                )
                return "history_end"

            # Any unparseable entry (null/non-dict/malformed) means page completeness cannot be proven.
            if page.parse_errors > 0 or not page.records:
                if page.records:
                    self.store.insert_messages(page.records)
                self._ephemeral_cursors.pop(job.id, None)
                err_msg = (
                    f"page had {page.parse_errors}/{page.raw_count} unparseable message(s)"
                    if page.parse_errors > 0
                    else f"failed to parse all {page.raw_count} message(s) on page"
                )
                self.store.fail_job(job.id, err_msg)
                logger.warning(
                    "GroupHistory[fail]: group=%s job=%d raw=%d parse_errors=%d stop_reason=parse_failed",
                    job.group_id,
                    job.id,
                    page.raw_count,
                    page.parse_errors,
                )
                return "parse_failed"

            if page.has_native_seq and page.oldest_seq is not None:
                next_anchor: int | None = page.oldest_seq
                next_persisted_cursor: int | None = page.oldest_seq
                use_message_id = False
                self._ephemeral_cursors.pop(job.id, None)
            else:
                # Fallback backend without message_seq: keep message_id in process memory only.
                next_anchor = page.oldest_message_id
                next_persisted_cursor = None
                use_message_id = True
                if next_anchor is not None:
                    self._ephemeral_cursors[job.id] = next_anchor

            inserted = self.store.insert_messages_and_update_cursor(
                job.id,
                page.records,
                next_persisted_cursor,
            )
            last_persisted_cursor = next_persisted_cursor

            logger.info(
                "GroupHistory[page]: group=%s job=%d page=%d anchor=%s next=%s raw=%d inserted=%d min_time=%s want_from=%d",
                job.group_id,
                job.id,
                pages_fetched,
                anchor,
                next_anchor,
                page.raw_count,
                inserted,
                page.min_time,
                job.want_from,
            )

            # 1) Strictly crossed target start time (using `<` prevents missing same-second messages split across pages).
            if page.min_time is not None and page.min_time < job.want_from:
                self._ephemeral_cursors.pop(job.id, None)
                self.store.complete_job_with_coverage(
                    job.id,
                    job.group_id,
                    job.want_from,
                    job.want_to,
                )
                logger.info(
                    "GroupHistory[done]: group=%s job=%d pages=%d stop_reason=reached_want_from",
                    job.group_id,
                    job.id,
                    pages_fetched,
                )
                return "reached_want_from"

            # 2) Connected cleanly inside an existing confirmed coverage interval that covers want_from.
            if page.min_time is not None:
                covering = self.store.find_covering_interval(job.group_id, page.min_time)
                if (
                    covering is not None
                    and covering.start_ts <= job.want_from
                    and page.min_time < covering.end_ts
                ):
                    self._ephemeral_cursors.pop(job.id, None)
                    self.store.complete_job_with_coverage(
                        job.id,
                        job.group_id,
                        job.want_from,
                        job.want_to,
                    )
                    logger.info(
                        "GroupHistory[done]: group=%s job=%d pages=%d stop_reason=hit_coverage",
                        job.group_id,
                        job.id,
                        pages_fetched,
                    )
                    return "hit_coverage"

            # 3) Guard against non-advancing cursor (either reached earliest single message or server bug).
            if next_anchor is None or (anchor is not None and next_anchor >= anchor):
                self._ephemeral_cursors.pop(job.id, None)
                if inserted == 0 and page.raw_count <= 1:
                    self.store.complete_job_with_coverage(
                        job.id,
                        job.group_id,
                        job.want_from,
                        job.want_to,
                    )
                    logger.info(
                        "GroupHistory[done]: group=%s job=%d pages=%d stop_reason=history_end",
                        job.group_id,
                        job.id,
                        pages_fetched,
                    )
                    return "history_end"

                self.store.fail_job(
                    job.id,
                    f"cursor did not advance (anchor={anchor}, next={next_anchor})",
                )
                logger.warning(
                    "GroupHistory[fail]: group=%s job=%d anchor=%s next=%s stop_reason=cursor_stalled",
                    job.group_id,
                    job.id,
                    anchor,
                    next_anchor,
                )
                return "cursor_stalled"

            anchor = next_anchor
            if self.config.server_call_delay > 0:
                await asyncio.sleep(self.config.server_call_delay)
