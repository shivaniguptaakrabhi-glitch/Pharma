"""Unit tests for pharma_pipeline/sensors.py."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from pharma_pipeline.sensors import (
    COOLDOWN_SECONDS,
    EXHAUSTED_COOLDOWN_SECONDS,
    MAX_ATTEMPTS,
    decide_cycle,
    list_r2_shards,
    plan_shard_runs,
)
from tests.conftest import FakeS3Client


def test_decide_cycle_all_states():
    now = datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc)

    # No previous cycle
    start, refresh, _ = decide_cycle(None, now, interval_days=7, refresh_days=30, retry_hours=6)
    assert (start, refresh) == (True, False)

    # Finished recently -> wait
    recent = (now - timedelta(days=2)).isoformat()
    start, refresh, _ = decide_cycle(
        {"status": "finished", "finished_at": recent, "last_full_refresh_at": recent},
        now,
        interval_days=7,
        refresh_days=30,
        retry_hours=6,
    )
    assert (start, refresh) == (False, False)

    # Finished past interval, refresh due
    old_finish = (now - timedelta(days=8)).isoformat()
    old_refresh = (now - timedelta(days=31)).isoformat()
    start, refresh, _ = decide_cycle(
        {"status": "finished", "finished_at": old_finish, "last_full_refresh_at": old_refresh},
        now,
        interval_days=7,
        refresh_days=30,
        retry_hours=6,
    )
    assert (start, refresh) == (True, True)

    # Blocked by captcha -> retries after retry_hours (6h), not 7 days
    blocked_at = (now - timedelta(hours=7)).isoformat()
    start, _, reason = decide_cycle(
        {"status": "finished", "finished_at": blocked_at, "stages": {"crawl": {"blocked_captcha": True}}},
        now,
        interval_days=7,
        refresh_days=30,
        retry_hours=6,
    )
    assert start is True
    assert "anti-bot" in reason

    # Interrupted running cycle -> waits retry_hours
    touched_recent = (now - timedelta(hours=2)).isoformat()
    start, _, _ = decide_cycle(
        {"status": "running", "updated_at": touched_recent},
        now,
        interval_days=7,
        refresh_days=30,
        retry_hours=6,
    )
    assert start is False


def test_plan_shard_runs_cooldown_and_backoff():
    current = {"part_01": ("1mg/partitions/part_01.json", "e1"), "part_02": ("1mg/partitions/part_02.json", "e2")}
    loaded = {"part_01": "e1", "part_02": None}

    # First time seeing part_02
    reqs, cursor, exhausted = plan_shard_runs(
        current,
        loaded=lambda pk: loaded[pk],
        in_flight=lambda _pk: False,
        cursor={},
        now=1000.0,
    )
    assert reqs == [("part_02", "1mg/partitions/part_02.json", "e2", 1)]
    assert exhausted == []

    # Within cooldown -> skipped
    reqs2, _, _ = plan_shard_runs(
        current,
        loaded=lambda pk: loaded[pk],
        in_flight=lambda _pk: False,
        cursor=cursor,
        now=1000.0 + COOLDOWN_SECONDS - 10,
    )
    assert reqs2 == []

    # After MAX_ATTEMPTS -> enters exhausted backoff
    maxed_cursor = {"part_02": {"etag": "e2", "attempts": MAX_ATTEMPTS, "at": 1000.0}}
    reqs3, cursor3, exhausted3 = plan_shard_runs(
        current,
        loaded=lambda pk: loaded[pk],
        in_flight=lambda _pk: False,
        cursor=maxed_cursor,
        now=1000.0 + COOLDOWN_SECONDS + 1,
    )
    assert reqs3 == []
    assert exhausted3 == ["part_02"]
    assert cursor3["part_02"]["exhausted_notified"] is True

    # After EXHAUSTED_COOLDOWN_SECONDS -> slow recovery probe fires
    reqs4, _, _ = plan_shard_runs(
        current,
        loaded=lambda pk: loaded[pk],
        in_flight=lambda _pk: False,
        cursor=cursor3,
        now=1000.0 + EXHAUSTED_COOLDOWN_SECONDS + 1,
    )
    assert len(reqs4) == 1 and reqs4[0][3] == MAX_ATTEMPTS + 1


def test_list_r2_shards_filters_and_precedence(fake_s3: FakeS3Client):
    fake_s3.put_object("test-bucket", "1mg/partitions/part_01.json", "[]")
    fake_s3.put_object("test-bucket", "1mg/partitions/notes.txt", "ignore")
    fake_s3.put_object("test-bucket", "1mg/shards/part_01.json", "[]")  # shadowed by partitions/
    fake_s3.put_object("test-bucket", "1mg/shards/part_02.json", "[]")  # fallback used

    found, ignored = list_r2_shards(fake_s3, "test-bucket", ("1mg/partitions/", "1mg/shards/"))
    assert set(found.keys()) == {"part_01", "part_02"}
    assert found["part_01"][0] == "1mg/partitions/part_01.json"
    assert found["part_02"][0] == "1mg/shards/part_02.json"
    assert ignored == ["1mg/partitions/notes.txt"]
