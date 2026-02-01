import asyncio
import json
from pathlib import Path

import pytest

from interface import Persistence_Module
from QueneBatchHandle import writein_error


@pytest.mark.asyncio
async def test_persistence_append_writes_jsonl_and_increments_counter(tmp_path: Path):
    """append() should be flushed by the logger loop into logs/log_<id>.jsonl with counter."""

    table = {}
    pm = Persistence_Module(table, max_batch=3, max_wait=0.05, max_queue_size=10, counter=0, log_id=0)

    # Redirect IO to pytest temp dir
    pm.logger.log_dir = str(tmp_path / "logs")
    pm.snapshotter.snapshot_path = str(tmp_path / "snapshots" / "snapshot.json")

    await pm.start(enable_snapshot_loop=False)
    try:
        # enqueue a few records
        await pm.append({"event_id": "e1", "type": 1, "user_id": "u1", "x": 10})
        await pm.append({"event_id": "e2", "type": 2, "user_id": "u2", "alert_needed": False})
        await pm.append({"event_id": "e3", "type": 2, "user_id": "u3", "alert_needed": True})

        # Wait until processed
        await asyncio.wait_for(pm.logger.queue.join(), timeout=2)

        log_path = tmp_path / "logs" / "log_0.jsonl"
        assert log_path.exists()

        lines = [json.loads(x) for x in log_path.read_text(encoding="utf-8").splitlines() if x.strip()]
        assert len(lines) == 3
        assert [r["counter"] for r in lines] == [0, 1, 2]
        assert pm.logger.counter == 3
    finally:
        await pm.stop(final_snapshot=False)


@pytest.mark.asyncio
async def test_snapshot_once_creates_snapshot_and_rotates_log(tmp_path: Path):
    """snapshot_once() should fsync, write snapshot atomically, close current log, and bump log_id."""

    table = {"u1": {"a": 1}}
    pm = Persistence_Module(table, max_batch=10, max_wait=0.05, max_queue_size=100, counter=0, log_id=0)
    pm.logger.log_dir = str(tmp_path / "logs")
    pm.snapshotter.snapshot_path = str(tmp_path / "snapshots" / "snapshot.json")

    await pm.start(enable_snapshot_loop=False)
    try:
        await pm.append({"event_id": "e1", "type": 1, "user_id": "u1", "a": 1})
        await asyncio.wait_for(pm.logger.queue.join(), timeout=2)

        await pm.snapshot_once()

        # Snapshot exists
        snap_path = tmp_path / "snapshots" / "snapshot.json"
        assert snap_path.exists()

        snap_obj = json.loads(snap_path.read_text(encoding="utf-8"))
        assert snap_obj["id"] == 0
        assert "ts" in snap_obj
        assert snap_obj["table"] == table

        # Logger rotated
        assert pm.logger.log_id == 1
        assert pm.logger._file is None

        # Next write should go to log_1.jsonl
        await pm.append({"event_id": "e2", "type": 2, "user_id": "u1", "alert_needed": True})
        await asyncio.wait_for(pm.logger.queue.join(), timeout=2)
        assert (tmp_path / "logs" / "log_1.jsonl").exists()
    finally:
        await pm.stop(final_snapshot=False)


@pytest.mark.asyncio
async def test_snapshot_loop_fails_fast_on_snapshot_error(tmp_path: Path, monkeypatch):
    """If snapshotter.take_snapshot fails, the background loop should raise writein_error (fail-fast)."""

    table = {}
    pm = Persistence_Module(table, max_batch=2, max_wait=0.05, max_queue_size=10, counter=0, log_id=0)
    pm.logger.log_dir = str(tmp_path / "logs")
    pm.snapshotter.snapshot_path = str(tmp_path / "snapshots" / "snapshot.json")

    async def boom():
        raise RuntimeError("disk full")

    monkeypatch.setattr(pm.snapshotter, "take_snapshot", boom)

    await pm.start(enable_snapshot_loop=True, snapshot_threshold=1, poll_interval=0.01)
    try:
        await pm.append({"event_id": "e1", "type": 1, "user_id": "u1"})
        await asyncio.wait_for(pm.logger.queue.join(), timeout=2)

        # The snapshot loop should fail soon after threshold hit
        with pytest.raises(writein_error):
            await asyncio.wait_for(pm._snapshot_task, timeout=1)
    finally:
        # stop() should tolerate already-failed snapshot task
        await pm.stop(final_snapshot=False)
