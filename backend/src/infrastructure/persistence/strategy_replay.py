"""Bounded local snapshots for replaying experimental strategy decisions."""

import json
import shutil
import sqlite3
import zlib
from collections.abc import Sequence
from contextlib import closing
from datetime import UTC
from pathlib import Path
from typing import Any

from src.domain.scalp_replay import canonical, digest
from src.domain.strategies.contracts import (
    StrategyContext,
    StrategyEvaluation,
    StrategyStatus,
    TradingStrategyId,
)

_MAX_CAPTURE_BYTES = 16 * 1024 * 1024
_PAGE_BYTES = 4096
_MAX_PAGES = 32768  # 128 MiB per SQLite segment
_SEGMENTS_PER_HOUR = 2
_LANE_BYTES = 2 * 1024**3  # Separate lifetime quotas for READY and bulk, never auto-delete.


def _insert_capture(path: Path, pages: int, key: str, data: bytes) -> bool:
    """Let SQLite enforce the file ceiling including the hash index and page overhead."""
    try:
        with closing(sqlite3.connect(path, timeout=1)) as db, db:
            db.execute(f"PRAGMA page_size = {_PAGE_BYTES}")
            if db.execute("PRAGMA page_size").fetchone()[0] != _PAGE_BYTES:
                raise OSError("Unexpected replay page size")
            db.execute(f"PRAGMA max_page_count = {pages}")
            db.execute("BEGIN IMMEDIATE")
            db.execute("CREATE TABLE IF NOT EXISTS captures (hash TEXT PRIMARY KEY, data BLOB)")
            db.execute("INSERT INTO captures VALUES (?, ?)", (key, data))
    except sqlite3.Error as error:
        if getattr(error, "sqlite_errorcode", None) != sqlite3.SQLITE_FULL:
            raise
        return False
    return True


class StrategyReplayArchive:
    """Store each versioned input and its expected outputs by content hash."""

    def __init__(self, directory: Path) -> None:
        self._directory = directory

    def write(
        self,
        snapshot: StrategyContext,
        policy: dict[str, Any],
        orderbook_only: bool,
        selected: Sequence[TradingStrategyId],
        expected: Sequence[StrategyEvaluation],
        legacy_policy: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Return a replay reference or an explicit reason when capture is unavailable."""
        payload = canonical(
            {
                "version": 1,
                "snapshot": snapshot.model_dump(mode="json"),
                "policy": policy,
                "legacy_policy": legacy_policy,
                "orderbook_only": orderbook_only,
                "selected": selected,
                "expected": [row.model_dump(mode="json") for row in expected],
            }
        )
        if len(payload) > _MAX_CAPTURE_BYTES:
            return {"replayable": False, "reason": "capture_size_limit"}
        key = digest(payload)
        hour = snapshot.as_of.astimezone(UTC).strftime("%Y%m%d-%H")
        lane = "ready" if any(row.status is StrategyStatus.READY for row in expected) else "bulk"
        try:
            data = zlib.compress(payload)
            self._directory.mkdir(parents=True, exist_ok=True)
            # Serialize quota accounting and rotation across workers, even at UTC rollover.
            # An independent lock keeps bulk compression and writes out of the READY lane.
            lock = self._directory / f".strategies-{lane}.lock"
            if lock.is_symlink():
                raise OSError("Invalid strategy replay lock")
            with closing(sqlite3.connect(lock, timeout=1)) as db, db:
                db.execute("BEGIN IMMEDIATE")
                return self._store(lane, hour, key, data)
        except sqlite3.Error as error:
            if getattr(error, "sqlite_errorcode", None) in (
                sqlite3.SQLITE_BUSY,
                sqlite3.SQLITE_LOCKED,
            ):
                return {"replayable": False, "reason": "archive_busy"}
            return {"replayable": False, "reason": "archive_unavailable"}
        except OSError:
            return {"replayable": False, "reason": "archive_unavailable"}

    def _store(self, lane: str, hour: str, key: str, data: bytes) -> dict[str, Any]:
        # Never modify pre-rotation strategies-YYYYMMDD-HH.sqlite3 evidence.
        used = 0
        for existing in self._directory.iterdir():
            if not existing.match(f"strategies-*-{lane}-*.sqlite3"):
                continue
            if existing.is_symlink() or not existing.is_file():
                raise OSError("Invalid strategy replay segment")
            used += existing.stat().st_size
        remaining = max(0, _LANE_BYTES - used)
        paths = [
            self._directory / f"strategies-{hour}-{lane}-{index:02}.sqlite3"
            for index in range(_SEGMENTS_PER_HOUR)
        ]
        # Retries still recover the exact reference after restart and quota exhaustion.
        for path in paths:
            if path.exists() and path.stat().st_size:
                with closing(sqlite3.connect(path, timeout=1)) as db:
                    if db.execute("SELECT 1 FROM captures WHERE hash = ?", (key,)).fetchone():
                        return {"replayable": True, "archive": path.name, "sha256": key}
        total_constrained = False
        for path in paths:
            size = path.stat().st_size if path.exists() else 0
            pages = min(_MAX_PAGES, (size + remaining) // _PAGE_BYTES)
            total_constrained |= pages < _MAX_PAGES
            # Append-only BLOBs can share the last leaf but require new overflow pages.
            if pages < 3 or len(data) > min(
                (pages - 2) * _PAGE_BYTES, (pages + 1) * _PAGE_BYTES - size
            ):
                continue
            if _insert_capture(path, pages, key, data):
                return {"replayable": True, "archive": path.name, "sha256": key}
            # SQLite reports SQLITE_FULL both for page limits and a full filesystem.
            if shutil.disk_usage(self._directory).free < len(data) + 3 * _PAGE_BYTES:
                return {"replayable": False, "reason": "archive_storage_limit"}
        limit = "total" if total_constrained else "hour"
        return {"replayable": False, "reason": f"archive_{lane}_{limit}_limit"}


def load_strategy_capture(path: Path, key: str) -> dict[str, Any] | None:
    """Read an immutable capture without creating or changing an archive."""
    uri = path.resolve(strict=True).as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        row = db.execute("SELECT data FROM captures WHERE hash = ?", (key,)).fetchone()
    if row is None:
        return None
    decoder = zlib.decompressobj()
    payload = decoder.decompress(row[0], _MAX_CAPTURE_BYTES + 1)
    if (
        len(payload) > _MAX_CAPTURE_BYTES
        or not decoder.eof
        or decoder.unused_data
        or digest(payload) != key
    ):
        raise ValueError("Invalid strategy replay capture.")
    value = json.loads(payload)
    if not isinstance(value, dict) or value.get("version") != 1:
        raise ValueError("Unsupported strategy replay capture version.")
    return value
