"""SQLite storage layer with explicit coverage intervals and durable sync jobs."""

from __future__ import annotations

import sqlite3
import threading
import time
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from .log import get_logger
from .models import JOB_PRIORITY_HIGH, JOB_PRIORITY_LOW, MessageRecord, SyncJob, TimeRange

logger = get_logger(__name__)


def _escape_like(keyword: str) -> str:
    return keyword.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


class HistoryStore:
    """Thread-safe SQLite store for group messages, explicit coverage ranges, and jobs."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(self.db_path),
            timeout=10.0,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self.fts_enabled = False
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA busy_timeout=5000;")

            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS messages (
                    group_id   TEXT    NOT NULL,
                    seq        INTEGER NOT NULL,
                    message_id INTEGER,
                    time       INTEGER NOT NULL,
                    user_id    TEXT,
                    nickname   TEXT,
                    card       TEXT,
                    text       TEXT,
                    raw_json   TEXT,
                    PRIMARY KEY (group_id, seq)
                );

                CREATE INDEX IF NOT EXISTS idx_messages_time
                    ON messages(group_id, time);

                CREATE INDEX IF NOT EXISTS idx_messages_user_time
                    ON messages(group_id, user_id, time);

                CREATE TABLE IF NOT EXISTS coverage (
                    group_id  TEXT    NOT NULL,
                    start_ts  INTEGER NOT NULL,
                    end_ts    INTEGER NOT NULL,
                    PRIMARY KEY (group_id, start_ts)
                );

                CREATE TABLE IF NOT EXISTS jobs (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    group_id    TEXT    NOT NULL,
                    want_from   INTEGER NOT NULL,
                    want_to     INTEGER NOT NULL,
                    cursor_seq  INTEGER,
                    state       TEXT    NOT NULL DEFAULT 'queued',
                    error       TEXT,
                    updated_at  INTEGER,
                    priority    INTEGER NOT NULL DEFAULT 10
                );

                CREATE INDEX IF NOT EXISTS idx_jobs_state
                    ON jobs(state, id);

                CREATE INDEX IF NOT EXISTS idx_jobs_group_state
                    ON jobs(group_id, state);
                """
            )

            # Non-destructive migration for existing v1.0.x databases lacking jobs.priority.
            job_cols = {
                row["name"] for row in self._conn.execute("PRAGMA table_info(jobs)").fetchall()
            }
            if "priority" not in job_cols:
                self._conn.execute(
                    f"ALTER TABLE jobs ADD COLUMN priority INTEGER NOT NULL DEFAULT {JOB_PRIORITY_LOW}"
                )
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_jobs_state_priority ON jobs(state, priority, id)"
            )

            # Optional FTS5 trigram index for fast substring search (SQLite >= 3.34).
            try:
                self._conn.executescript(
                    """
                    CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
                        text,
                        content='messages',
                        content_rowid='rowid',
                        tokenize='trigram'
                    );

                    CREATE TRIGGER IF NOT EXISTS messages_ai AFTER INSERT ON messages BEGIN
                        INSERT INTO messages_fts(rowid, text) VALUES (new.rowid, new.text);
                    END;

                    CREATE TRIGGER IF NOT EXISTS messages_ad AFTER DELETE ON messages BEGIN
                        INSERT INTO messages_fts(messages_fts, rowid, text)
                        VALUES('delete', old.rowid, old.text);
                    END;
                    """
                )
                self.fts_enabled = True
            except sqlite3.OperationalError:
                self.fts_enabled = False
                logger.debug("SQLite FTS5 trigram unavailable; falling back to LIKE queries.")

            self._conn.commit()

    def close(self) -> None:
        """Close the SQLite connection."""
        with self._lock:
            self._conn.close()

    # ------------------------------------------------------------------
    # Messages
    # ------------------------------------------------------------------

    def _insert_messages_in_tx(self, records: Iterable[MessageRecord]) -> int:
        inserted = 0
        sql = """
            INSERT INTO messages (
                group_id, seq, message_id, time, user_id, nickname, card, text, raw_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(group_id, seq) DO NOTHING
        """
        cur = self._conn.cursor()
        for rec in records:
            cur.execute(
                sql,
                (
                    rec.group_id,
                    rec.seq,
                    rec.message_id,
                    rec.time,
                    rec.user_id,
                    rec.nickname,
                    rec.card,
                    rec.text,
                    rec.raw_json,
                ),
            )
            if cur.rowcount > 0:
                inserted += 1
        return inserted

    def insert_messages(self, records: Iterable[MessageRecord]) -> int:
        """Insert messages with (group_id, seq) deduplication. Returns newly inserted count."""
        with self._lock:
            try:
                inserted = self._insert_messages_in_tx(records)
                self._conn.commit()
                return inserted
            except Exception:
                self._conn.rollback()
                raise

    def insert_messages_and_update_cursor(
        self,
        job_id: int,
        records: Iterable[MessageRecord],
        cursor_seq: int | None,
        now_ts: int | None = None,
    ) -> int:
        """Atomically insert a page of messages and persist the job's cursor_seq."""
        ts = int(now_ts if now_ts is not None else time.time())
        with self._lock:
            try:
                inserted = self._insert_messages_in_tx(records)
                self._conn.execute(
                    "UPDATE jobs SET cursor_seq = ?, updated_at = ? WHERE id = ?",
                    (cursor_seq, ts, job_id),
                )
                self._conn.commit()
                return inserted
            except Exception:
                self._conn.rollback()
                raise

    def query_messages(
        self,
        group_id: str,
        start_ts: int,
        end_ts: int,
        *,
        keyword: str | None = None,
        user_id: str | None = None,
        limit: int = 50,
    ) -> tuple[list[MessageRecord], int]:
        """Query local messages only. Returns (latest_messages_asc, total_matched)."""
        limit = max(1, min(100, int(limit)))
        kw = (keyword or "").strip()
        uid = (user_id or "").strip()

        conditions = ["m.group_id = ?", "m.time >= ?", "m.time <= ?"]
        params: list[Any] = [str(group_id), int(start_ts), int(end_ts)]

        if uid:
            conditions.append("m.user_id = ?")
            params.append(uid)

        use_fts = self.fts_enabled and len(kw) >= 3
        from_clause = "FROM messages m"
        if kw:
            if use_fts:
                escaped_fts = '"' + kw.replace('"', '""') + '"'
                from_clause = "FROM messages m JOIN messages_fts f ON f.rowid = m.rowid"
                conditions.append("f.text MATCH ?")
                params.append(escaped_fts)
            else:
                conditions.append("m.text LIKE ? ESCAPE '\\'")
                params.append(f"%{_escape_like(kw)}%")

        where_sql = " AND ".join(conditions)

        with self._lock:
            total_row = self._conn.execute(
                f"SELECT COUNT(*) AS cnt {from_clause} WHERE {where_sql}",
                params,
            ).fetchone()
            total_matched = int(total_row["cnt"]) if total_row else 0

            rows = self._conn.execute(
                f"""
                SELECT m.group_id, m.seq, m.message_id, m.time,
                       m.user_id, m.nickname, m.card, m.text, m.raw_json
                {from_clause}
                WHERE {where_sql}
                ORDER BY m.time DESC, m.seq DESC
                LIMIT ?
                """,
                [*params, limit],
            ).fetchall()

        records = [
            MessageRecord(
                group_id=row["group_id"],
                seq=int(row["seq"]),
                message_id=int(row["message_id"]) if row["message_id"] is not None else None,
                time=int(row["time"]),
                user_id=row["user_id"] or "",
                nickname=row["nickname"] or "",
                card=row["card"] or "",
                text=row["text"] or "",
                raw_json=row["raw_json"],
            )
            for row in reversed(rows)
        ]
        return records, total_matched

    # ------------------------------------------------------------------
    # Explicit Coverage Intervals
    # ------------------------------------------------------------------

    def get_coverage(self, group_id: str) -> list[TimeRange]:
        """Return sorted, non-overlapping confirmed coverage ranges for a group."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT start_ts, end_ts FROM coverage WHERE group_id = ? ORDER BY start_ts ASC",
                (str(group_id),),
            ).fetchall()
        return [TimeRange(int(r["start_ts"]), int(r["end_ts"])) for r in rows]

    def _add_coverage_in_tx(self, group_id: str, start_ts: int, end_ts: int) -> None:
        if end_ts < start_ts:
            return
        gid = str(group_id)
        rows = self._conn.execute(
            "SELECT start_ts, end_ts FROM coverage WHERE group_id = ? ORDER BY start_ts ASC",
            (gid,),
        ).fetchall()

        intervals: list[tuple[int, int]] = [(int(r["start_ts"]), int(r["end_ts"])) for r in rows]
        intervals.append((int(start_ts), int(end_ts)))
        intervals.sort(key=lambda item: (item[0], item[1]))

        merged: list[tuple[int, int]] = []
        for s, e in intervals:
            if not merged or s > merged[-1][1] + 1:
                merged.append((s, e))
            else:
                merged[-1] = (merged[-1][0], max(merged[-1][1], e))

        self._conn.execute("DELETE FROM coverage WHERE group_id = ?", (gid,))
        self._conn.executemany(
            "INSERT INTO coverage (group_id, start_ts, end_ts) VALUES (?, ?, ?)",
            [(gid, s, e) for s, e in merged],
        )

    def add_coverage(self, group_id: str, start_ts: int, end_ts: int) -> None:
        """Record a confirmed coverage interval, merging overlapping or adjacent intervals."""
        with self._lock:
            try:
                self._add_coverage_in_tx(group_id, start_ts, end_ts)
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise

    def compute_missing_ranges(
        self,
        group_id: str,
        start_ts: int,
        end_ts: int,
    ) -> list[TimeRange]:
        """Return uncovered sub-intervals within [start_ts, end_ts]."""
        start_ts = int(start_ts)
        end_ts = int(end_ts)
        if end_ts < start_ts:
            return []

        covered = self.get_coverage(group_id)
        missing: list[TimeRange] = []
        cursor = start_ts

        for rng in covered:
            if rng.end_ts < cursor:
                continue
            if rng.start_ts > end_ts:
                break
            if rng.start_ts > cursor:
                missing.append(TimeRange(cursor, min(rng.start_ts - 1, end_ts)))
            cursor = max(cursor, rng.end_ts + 1)
            if cursor > end_ts:
                break

        if cursor <= end_ts:
            missing.append(TimeRange(cursor, end_ts))

        return missing

    def find_covering_interval(self, group_id: str, ts: int) -> TimeRange | None:
        """Return the confirmed coverage interval containing ts, if any."""
        ts = int(ts)
        with self._lock:
            row = self._conn.execute(
                """
                SELECT start_ts, end_ts FROM coverage
                WHERE group_id = ? AND start_ts <= ? AND end_ts >= ?
                LIMIT 1
                """,
                (str(group_id), ts, ts),
            ).fetchone()
        if row is None:
            return None
        return TimeRange(int(row["start_ts"]), int(row["end_ts"]))

    # ------------------------------------------------------------------
    # Persistent Sync Jobs
    # ------------------------------------------------------------------

    @staticmethod
    def _row_to_job(row: sqlite3.Row) -> SyncJob:
        keys = row.keys()
        priority = (
            int(row["priority"])
            if "priority" in keys and row["priority"] is not None
            else JOB_PRIORITY_LOW
        )
        return SyncJob(
            id=int(row["id"]),
            group_id=row["group_id"],
            want_from=int(row["want_from"]),
            want_to=int(row["want_to"]),
            cursor_seq=int(row["cursor_seq"]) if row["cursor_seq"] is not None else None,
            state=row["state"],
            error=row["error"],
            updated_at=int(row["updated_at"]) if row["updated_at"] is not None else 0,
            priority=priority,
        )

    def enqueue_job(
        self,
        group_id: str,
        want_from: int,
        want_to: int,
        now_ts: int | None = None,
        *,
        priority: int = JOB_PRIORITY_HIGH,
    ) -> tuple[SyncJob, bool]:
        """Enqueue a backfill job, deduplicating/merging with overlapping queued/running jobs.

        Lower ``priority`` numbers run first (0 = user query/manual, 10 = background warmup/sync).
        Returns ``(job, created_or_expanded)``.
        """
        gid = str(group_id)
        w_from = int(want_from)
        w_to = int(want_to)
        if w_to < w_from:
            w_from, w_to = w_to, w_from
        prio = int(priority)
        ts = int(now_ts if now_ts is not None else time.time())

        with self._lock:
            try:
                existing_rows = self._conn.execute(
                    """
                    SELECT * FROM jobs
                    WHERE group_id = ? AND state IN ('queued', 'running')
                    ORDER BY priority ASC, id ASC
                    """,
                    (gid,),
                ).fetchall()

                for row in existing_rows:
                    ex_from = int(row["want_from"])
                    ex_to = int(row["want_to"])
                    ex_prio = (
                        int(row["priority"]) if row["priority"] is not None else JOB_PRIORITY_LOW
                    )
                    # Already fully covered by an active job
                    if ex_from <= w_from and ex_to >= w_to:
                        # Promote priority if a higher-priority request hits a queued background job
                        if row["state"] == "queued" and prio < ex_prio:
                            self._conn.execute(
                                "UPDATE jobs SET priority = ?, updated_at = ? WHERE id = ?",
                                (prio, ts, row["id"]),
                            )
                            self._conn.commit()
                            promoted = self._conn.execute(
                                "SELECT * FROM jobs WHERE id = ?",
                                (row["id"],),
                            ).fetchone()
                            assert promoted is not None
                            return self._row_to_job(promoted), False
                        return self._row_to_job(row), False
                    # Merge into overlapping/adjacent queued job
                    if row["state"] == "queued" and not (w_to < ex_from - 1 or w_from > ex_to + 1):
                        new_from = min(ex_from, w_from)
                        new_to = max(ex_to, w_to)
                        new_prio = min(ex_prio, prio)
                        # If new_to expanded beyond old want_to, reset cursor so newer tail is fetched
                        new_cursor = None if new_to > ex_to else row["cursor_seq"]
                        self._conn.execute(
                            """
                            UPDATE jobs
                            SET want_from = ?, want_to = ?, cursor_seq = ?, priority = ?, updated_at = ?
                            WHERE id = ?
                            """,
                            (new_from, new_to, new_cursor, new_prio, ts, row["id"]),
                        )
                        self._conn.commit()
                        updated = self._conn.execute(
                            "SELECT * FROM jobs WHERE id = ?",
                            (row["id"],),
                        ).fetchone()
                        assert updated is not None
                        return self._row_to_job(updated), True

                cur = self._conn.execute(
                    """
                    INSERT INTO jobs (
                        group_id, want_from, want_to, cursor_seq, state, error, updated_at, priority
                    )
                    VALUES (?, ?, ?, NULL, 'queued', NULL, ?, ?)
                    """,
                    (gid, w_from, w_to, ts, prio),
                )
                job_id = cur.lastrowid
                self._conn.commit()
                created = self._conn.execute(
                    "SELECT * FROM jobs WHERE id = ?",
                    (job_id,),
                ).fetchone()
                assert created is not None
                return self._row_to_job(created), True
            except Exception:
                self._conn.rollback()
                raise

    def recover_running_jobs(self, now_ts: int | None = None) -> int:
        """Reset any interrupted 'running' jobs back to 'queued' while keeping cursor_seq."""
        ts = int(now_ts if now_ts is not None else time.time())
        with self._lock:
            cur = self._conn.execute(
                """
                UPDATE jobs
                SET state = 'queued', updated_at = ?
                WHERE state = 'running'
                """,
                (ts,),
            )
            self._conn.commit()
            return cur.rowcount

    def claim_next_job(
        self,
        busy_groups: set[str],
        now_ts: int | None = None,
    ) -> SyncJob | None:
        """Claim the highest-priority (lowest number), oldest queued job for a non-busy group."""
        ts = int(now_ts if now_ts is not None else time.time())
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM jobs WHERE state = 'queued' ORDER BY priority ASC, id ASC"
            ).fetchall()
            for row in rows:
                if row["group_id"] in busy_groups:
                    continue
                self._conn.execute(
                    "UPDATE jobs SET state = 'running', updated_at = ? WHERE id = ?",
                    (ts, row["id"]),
                )
                self._conn.commit()
                claimed = self._conn.execute(
                    "SELECT * FROM jobs WHERE id = ?",
                    (row["id"],),
                ).fetchone()
                return self._row_to_job(claimed) if claimed else None
        return None

    def requeue_job(
        self,
        job_id: int,
        cursor_seq: int | None,
        now_ts: int | None = None,
    ) -> None:
        """Yield a job back to 'queued' after hitting tick budget, keeping cursor_seq."""
        ts = int(now_ts if now_ts is not None else time.time())
        with self._lock:
            self._conn.execute(
                """
                UPDATE jobs
                SET state = 'queued', cursor_seq = ?, updated_at = ?
                WHERE id = ?
                """,
                (cursor_seq, ts, job_id),
            )
            self._conn.commit()

    def complete_job_with_coverage(
        self,
        job_id: int,
        group_id: str,
        cov_start: int,
        cov_end: int,
        now_ts: int | None = None,
    ) -> None:
        """Atomically record confirmed coverage and mark the job done."""
        ts = int(now_ts if now_ts is not None else time.time())
        with self._lock:
            try:
                self._add_coverage_in_tx(group_id, cov_start, cov_end)
                self._conn.execute(
                    """
                    UPDATE jobs
                    SET state = 'done', error = NULL, updated_at = ?
                    WHERE id = ?
                    """,
                    (ts, job_id),
                )
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise

    def fail_job(
        self,
        job_id: int,
        error: str,
        now_ts: int | None = None,
    ) -> None:
        """Mark a job failed, preserving cursor_seq and leaving coverage untouched."""
        ts = int(now_ts if now_ts is not None else time.time())
        with self._lock:
            self._conn.execute(
                """
                UPDATE jobs
                SET state = 'failed', error = ?, updated_at = ?
                WHERE id = ?
                """,
                (error[:500], ts, job_id),
            )
            self._conn.commit()

    def cancel_job(
        self,
        job_id: int,
        reason: str,
        now_ts: int | None = None,
    ) -> None:
        """Mark a job cancelled (e.g. group removed from whitelist), leaving coverage untouched."""
        ts = int(now_ts if now_ts is not None else time.time())
        with self._lock:
            self._conn.execute(
                """
                UPDATE jobs
                SET state = 'cancelled', error = ?, updated_at = ?
                WHERE id = ?
                """,
                (reason[:500], ts, job_id),
            )
            self._conn.commit()

    def get_job(self, job_id: int) -> SyncJob | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        return self._row_to_job(row) if row else None

    def list_jobs(self, group_id: str | None = None, limit: int = 20) -> list[SyncJob]:
        with self._lock:
            if group_id is not None:
                rows = self._conn.execute(
                    "SELECT * FROM jobs WHERE group_id = ? ORDER BY id DESC LIMIT ?",
                    (str(group_id), limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM jobs ORDER BY id DESC LIMIT ?",
                    (limit,),
                ).fetchall()
        return [self._row_to_job(r) for r in rows]

    # ------------------------------------------------------------------
    # Retention & Stats
    # ------------------------------------------------------------------

    def prune_before(self, cutoff_ts: int, group_id: str | None = None) -> tuple[int, int]:
        """Delete messages older than cutoff_ts and trim coverage intervals accordingly.

        Returns ``(deleted_messages, affected_coverage_rows)``.
        """
        cutoff_ts = int(cutoff_ts)
        with self._lock:
            try:
                if group_id is not None:
                    gid = str(group_id)
                    msg_cur = self._conn.execute(
                        "DELETE FROM messages WHERE group_id = ? AND time < ?",
                        (gid, cutoff_ts),
                    )
                    target_groups = [gid]
                else:
                    msg_cur = self._conn.execute(
                        "DELETE FROM messages WHERE time < ?",
                        (cutoff_ts,),
                    )
                    rows = self._conn.execute(
                        "SELECT DISTINCT group_id FROM coverage WHERE start_ts < ?",
                        (cutoff_ts,),
                    ).fetchall()
                    target_groups = [r["group_id"] for r in rows]

                cov_changes = 0
                for gid in target_groups:
                    cov_rows = self._conn.execute(
                        "SELECT start_ts, end_ts FROM coverage WHERE group_id = ? ORDER BY start_ts ASC",
                        (gid,),
                    ).fetchall()
                    kept: list[tuple[int, int]] = []
                    for r in cov_rows:
                        s, e = int(r["start_ts"]), int(r["end_ts"])
                        if e < cutoff_ts:
                            cov_changes += 1
                            continue
                        if s < cutoff_ts:
                            kept.append((cutoff_ts, e))
                            cov_changes += 1
                        else:
                            kept.append((s, e))

                    self._conn.execute("DELETE FROM coverage WHERE group_id = ?", (gid,))
                    if kept:
                        self._conn.executemany(
                            "INSERT INTO coverage (group_id, start_ts, end_ts) VALUES (?, ?, ?)",
                            [(gid, s, e) for s, e in kept],
                        )

                self._conn.commit()
                return msg_cur.rowcount, cov_changes
            except Exception:
                self._conn.rollback()
                raise

    def list_known_groups(self) -> list[str]:
        """Return distinct group_ids that have local messages or coverage."""
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT DISTINCT group_id FROM coverage
                UNION
                SELECT DISTINCT group_id FROM messages
                ORDER BY group_id ASC
                """
            ).fetchall()
        return [str(r["group_id"]) for r in rows if r["group_id"]]

    def get_latest_coverage_end(self, group_id: str) -> int | None:
        """Return the latest confirmed coverage end_ts for a group, or None."""
        with self._lock:
            row = self._conn.execute(
                "SELECT MAX(end_ts) AS max_end FROM coverage WHERE group_id = ?",
                (str(group_id),),
            ).fetchone()
        if row is None or row["max_end"] is None:
            return None
        return int(row["max_end"])

    def get_group_stats(self, group_id: str) -> dict[str, Any]:
        """Return cache summary for a single group."""
        gid = str(group_id)
        with self._lock:
            row = self._conn.execute(
                """
                SELECT COUNT(*) AS cnt, MIN(time) AS min_t, MAX(time) AS max_t
                FROM messages
                WHERE group_id = ?
                """,
                (gid,),
            ).fetchone()
            coverage = self.get_coverage(gid)
            recent_jobs = self.list_jobs(gid, limit=5)

        return {
            "group_id": gid,
            "message_count": int(row["cnt"]) if row else 0,
            "min_time": int(row["min_t"]) if row and row["min_t"] is not None else None,
            "max_time": int(row["max_t"]) if row and row["max_t"] is not None else None,
            "coverage": coverage,
            "recent_jobs": recent_jobs,
            "fts_enabled": self.fts_enabled,
        }
