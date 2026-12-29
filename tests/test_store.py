"""Unit tests for HistoryStore: dedup, explicit coverage, jobs, query, and pruning."""

from __future__ import annotations

from pathlib import Path

from history_core.models import MessageRecord, TimeRange
from history_core.store import HistoryStore


def _rec(group: str, seq: int, ts: int, text: str, user_id: str = "1001") -> MessageRecord:
    return MessageRecord(
        group_id=group,
        seq=seq,
        message_id=100_000 + seq,
        time=ts,
        user_id=user_id,
        nickname="Tester",
        card="",
        text=text,
    )


def test_insert_dedup_on_group_and_seq(tmp_path: Path) -> None:
    store = HistoryStore(tmp_path / "test.db")
    try:
        r1 = _rec("100", 10, 1000, "hello")
        r2 = _rec("100", 11, 1010, "world")
        r2_dup = _rec("100", 11, 1010, "world-overlap")
        r_other_group = _rec("200", 11, 1010, "other-group")

        assert store.insert_messages([r1, r2]) == 2
        assert store.insert_messages([r2_dup, r_other_group]) == 1

        rows, total = store.query_messages("100", 0, 2000)
        assert total == 2
        assert [r.seq for r in rows] == [10, 11]
        assert rows[1].text == "world"
    finally:
        store.close()


def test_coverage_merge_and_missing_ranges_with_hole(tmp_path: Path) -> None:
    store = HistoryStore(tmp_path / "test.db")
    try:
        # Simulate angel_eye failure case: old coverage [100, 200] + recent [400, 500], hole in [201, 399]
        store.add_coverage("529", 100, 200)
        store.add_coverage("529", 400, 500)

        assert store.get_coverage("529") == [TimeRange(100, 200), TimeRange(400, 500)]
        assert store.compute_missing_ranges("529", 150, 450) == [TimeRange(201, 399)]
        assert store.compute_missing_ranges("529", 50, 550) == [
            TimeRange(50, 99),
            TimeRange(201, 399),
            TimeRange(501, 550),
        ]

        # Adjacent interval [201, 399] merges all three into a single [100, 500] range
        store.add_coverage("529", 201, 399)
        assert store.get_coverage("529") == [TimeRange(100, 500)]
        assert store.compute_missing_ranges("529", 100, 500) == []
    finally:
        store.close()


def test_job_dedup_merge_and_recovery(tmp_path: Path) -> None:
    store = HistoryStore(tmp_path / "test.db")
    try:
        j1, created1 = store.enqueue_job("529", 1000, 2000, now_ts=10)
        assert created1 is True

        # Sub-range is deduplicated
        j_sub, created_sub = store.enqueue_job("529", 1200, 1800, now_ts=11)
        assert created_sub is False
        assert j_sub.id == j1.id

        # Overlapping queued range merges and expands
        j_merge, created_merge = store.enqueue_job("529", 1800, 2500, now_ts=12)
        assert created_merge is True
        assert j_merge.id == j1.id
        assert (j_merge.want_from, j_merge.want_to) == (1000, 2500)

        # Claim job, save cursor, then simulate process restart recovery
        claimed = store.claim_next_job(set(), now_ts=13)
        assert claimed is not None and claimed.state == "running"
        store.insert_messages_and_update_cursor(
            claimed.id, [_rec("529", 50, 2400, "hi")], 50, now_ts=14
        )

        recovered = store.recover_running_jobs(now_ts=15)
        assert recovered == 1
        reloaded = store.get_job(claimed.id)
        assert reloaded is not None
        assert reloaded.state == "queued"
        assert reloaded.cursor_seq == 50
    finally:
        store.close()


def test_query_filters_and_prune_trims_coverage(tmp_path: Path) -> None:
    store = HistoryStore(tmp_path / "test.db")
    try:
        store.insert_messages(
            [
                _rec("529", 1, 1000, "今天吃火锅", user_id="1001"),
                _rec("529", 2, 2000, "明天开会讨论架构", user_id="1002"),
                _rec("529", 3, 3000, "火锅店推荐一下", user_id="1001"),
            ]
        )
        store.add_coverage("529", 500, 3500)

        rows, total = store.query_messages("529", 500, 3500, keyword="火锅")
        assert total == 2
        assert [r.seq for r in rows] == [1, 3]

        rows_u, total_u = store.query_messages("529", 500, 3500, user_id="1002")
        assert total_u == 1
        assert rows_u[0].seq == 2

        deleted, cov_changes = store.prune_before(2500, group_id="529")
        assert deleted == 2
        assert cov_changes == 1
        assert store.get_coverage("529") == [TimeRange(2500, 3500)]
    finally:
        store.close()


def test_job_priority_ordering_promotion_and_legacy_migration(tmp_path: Path) -> None:
    import sqlite3

    from history_core.models import JOB_PRIORITY_HIGH, JOB_PRIORITY_LOW

    # Simulate an existing v1.0.x database whose jobs table lacks the priority column
    db_path = tmp_path / "legacy.db"
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE jobs (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            group_id    TEXT    NOT NULL,
            want_from   INTEGER NOT NULL,
            want_to     INTEGER NOT NULL,
            cursor_seq  INTEGER,
            state       TEXT    NOT NULL DEFAULT 'queued',
            error       TEXT,
            updated_at  INTEGER
        );
        INSERT INTO jobs (group_id, want_from, want_to, cursor_seq, state, error, updated_at)
        VALUES ('100', 1000, 2000, NULL, 'queued', NULL, 10);
        """
    )
    conn.commit()
    conn.close()

    store = HistoryStore(db_path)
    try:
        # Legacy row preserved and defaulted to JOB_PRIORITY_LOW
        legacy_jobs = store.list_jobs("100")
        assert len(legacy_jobs) == 1
        assert legacy_jobs[0].priority == JOB_PRIORITY_LOW

        # Enqueue a high-priority user query for another group -> must be claimed before low-priority job
        j_high, _ = store.enqueue_job("200", 1000, 2000, now_ts=20, priority=JOB_PRIORITY_HIGH)
        claimed_first = store.claim_next_job(set(), now_ts=21)
        assert claimed_first is not None
        assert claimed_first.id == j_high.id
        assert claimed_first.group_id == "200"

        # High-priority query hitting existing queued low-priority job promotes its priority
        promoted, created = store.enqueue_job(
            "100", 1200, 1800, now_ts=22, priority=JOB_PRIORITY_HIGH
        )
        assert created is False
        assert promoted.id == legacy_jobs[0].id
        assert promoted.priority == JOB_PRIORITY_HIGH
    finally:
        store.close()
