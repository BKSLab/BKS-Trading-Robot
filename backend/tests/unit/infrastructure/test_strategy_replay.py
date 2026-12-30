"""Replay rotation must preserve all accepted hashes, including after process restart."""

import random
import sqlite3
import zlib
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from src.domain.scalp_replay import canonical, digest
from src.domain.strategies.contracts import StrategyContext, StrategyEvaluation, StrategyStatus
from src.infrastructure.persistence import strategy_replay as replay

NOW = datetime(2026, 12, 31, 23, 45, tzinfo=UTC)


def _capture(directory, seed, *, ready=False, hour=0):
    observed = NOW + timedelta(hours=hour)
    snapshot = StrategyContext(symbol="SOLUSDT", as_of=observed)
    row = StrategyEvaluation(
        strategy_id="pullback",
        symbol=snapshot.symbol,
        evaluated_at=observed,
        status=StrategyStatus.READY if ready else StrategyStatus.REJECTED,
        features={"input": random.Random(seed).randbytes(1800).hex()},
    )
    return replay.StrategyReplayArchive(directory).write(snapshot, {}, False, (), [row])


def _read(directory, reference):
    assert reference["replayable"], reference
    return replay.load_strategy_capture(directory / reference["archive"], reference["sha256"])


@pytest.mark.parametrize("ready", [True, False])
def test_two_segments_per_hour_and_independent_ready_capacity(tmp_path, monkeypatch, ready):
    # Three pages hold one compressed observation, its index and the SQLite schema.
    monkeypatch.setattr(replay, "_MAX_PAGES", 3)
    lane = "ready" if ready else "bulk"
    first, second = (_capture(tmp_path, seed, ready=ready) for seed in (1, 2))
    assert first["archive"] != second["archive"]
    assert _capture(tmp_path, 3, ready=ready) == {
        "replayable": False,
        "reason": f"archive_{lane}_hour_limit",
    }
    assert _capture(tmp_path, 2, ready=ready) == second
    assert _read(tmp_path, first) != _read(tmp_path, second)
    assert _read(tmp_path, _capture(tmp_path, 3, ready=not ready))
    assert _read(tmp_path, _capture(tmp_path, 3, ready=ready, hour=1))
    assert len(list(tmp_path.glob("strategies-*.sqlite3"))) == 4


def test_concurrent_hours_share_a_persistent_ceiling_and_keep_ready_reserve(tmp_path, monkeypatch):
    monkeypatch.setattr(replay, "_LANE_BYTES", 3 * replay._PAGE_BYTES)
    with ThreadPoolExecutor(max_workers=4) as workers:
        results = list(workers.map(lambda i: _capture(tmp_path, i, hour=i), range(4)))
    admitted = [i for i, result in enumerate(results) if result["replayable"]]
    assert len(admitted) == 1
    index = admitted[0]
    assert _capture(tmp_path, index, hour=index) == results[index]
    assert _read(tmp_path, results[index])
    assert {item["reason"] for item in results if not item["replayable"]} == {
        "archive_bulk_total_limit"
    }
    assert _read(tmp_path, _capture(tmp_path, 5, ready=True))
    assert _capture(tmp_path, 6, ready=True, hour=1)["reason"] == "archive_ready_total_limit"
    assert sum(path.stat().st_size for path in tmp_path.glob("*.sqlite3")) <= 2 * replay._LANE_BYTES


def test_concurrent_identical_ready_snapshots_share_one_reference(tmp_path):
    with ThreadPoolExecutor(max_workers=4) as workers:
        results = list(workers.map(lambda _: _capture(tmp_path, 1, ready=True), range(4)))
    assert all(result == results[0] for result in results)
    assert _read(tmp_path, results[0])["expected"][0]["status"] == "ready"


def test_legacy_hour_file_is_readable_unchanged_and_uses_same_payload_hash(tmp_path):
    snapshot = StrategyContext(symbol="SOLUSDT", as_of=NOW)
    original = {
        "version": 1,
        "snapshot": snapshot.model_dump(mode="json"),
        "policy": {},
        "legacy_policy": None,
        "orderbook_only": False,
        "selected": [],
        "expected": [],
    }
    payload = canonical(original)
    key = digest(payload)
    legacy = tmp_path / "strategies-20261231-23.sqlite3"
    with closing(sqlite3.connect(legacy)) as db, db:
        db.execute("CREATE TABLE captures (hash TEXT PRIMARY KEY, data BLOB)")
        db.execute("INSERT INTO captures VALUES (?, ?)", (key, zlib.compress(payload)))
    before = legacy.read_bytes()
    reference = replay.StrategyReplayArchive(tmp_path).write(snapshot, {}, False, (), [])
    assert reference["sha256"] == key
    assert replay.load_strategy_capture(legacy, key) == _read(tmp_path, reference) == original
    assert legacy.read_bytes() == before


def test_capture_size_and_storage_failures_report_distinct_reasons(tmp_path, monkeypatch):
    unavailable = tmp_path / "unavailable"
    unavailable.touch()
    assert _capture(unavailable, 1, ready=True)["reason"] == "archive_unavailable"
    monkeypatch.setattr(replay, "_MAX_CAPTURE_BYTES", 100)
    assert _capture(tmp_path, 1, ready=True)["reason"] == "capture_size_limit"


def test_full_device_does_not_report_lane_quota_or_overwrite_evidence(tmp_path, monkeypatch):
    monkeypatch.setattr(replay, "_MAX_PAGES", 3)
    original = _capture(tmp_path, 1)
    monkeypatch.setattr(replay.shutil, "disk_usage", lambda _: SimpleNamespace(free=0))
    assert _capture(tmp_path, 2)["reason"] == "archive_storage_limit"
    assert _read(tmp_path, original)
