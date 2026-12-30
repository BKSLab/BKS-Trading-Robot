"""Optional, bounded per-run storage outside the execution journal."""

import json
import sqlite3
import time
import zlib
from contextlib import closing
from pathlib import Path
from typing import Any
from uuid import UUID

from src.domain.scalp_replay import canonical, digest

MAX_CAPTURE_BYTES = 512 * 1024
_MAX_PAGES = 16_384  # 64 MiB per run with 4 KiB pages
_RETENTION_SECONDS = 7 * 86400


def _unpack(value: bytes) -> bytes:
    decompressor = zlib.decompressobj()
    data = decompressor.decompress(value, MAX_CAPTURE_BYTES + 1)
    if len(data) > MAX_CAPTURE_BYTES or not decompressor.eof or decompressor.unused_data:
        raise ValueError("Invalid compressed capture")
    return data


class ScalpReplayArchive:
    def __init__(self, directory: Path) -> None:
        self._directory = directory
        self._prune_after = 0.0

    def _prune(self, current: Path) -> None:
        now = time.time()
        if now < self._prune_after:
            return
        for path in self._directory.glob("scalp-*.sqlite3"):
            identifier = path.stem.removeprefix("scalp-")
            try:
                UUID(identifier)
            except ValueError:
                continue
            if (
                path != current
                and not path.is_symlink()
                and now - path.stat().st_mtime > _RETENTION_SECONDS
            ):
                path.unlink(missing_ok=True)
        self._prune_after = now + 3600

    def write(
        self,
        run_id: str,
        iteration_id: str,
        policy_hash: str,
        inputs: bytes,
        expected: dict[str, Any],
    ) -> dict[str, Any]:
        try:
            return self._write(run_id, iteration_id, policy_hash, inputs, expected)
        except (OSError, sqlite3.Error, ValueError):
            return {"replayable": False, "reason": "capture_storage_unavailable"}

    def _write(
        self,
        run_id: str,
        iteration_id: str,
        policy_hash: str,
        inputs: bytes,
        expected: dict[str, Any],
    ) -> dict[str, Any]:
        if len(inputs) > MAX_CAPTURE_BYTES:
            return {"replayable": False, "reason": "capture_size_limit"}
        filename = f"scalp-{UUID(run_id)}.sqlite3"
        path = self._directory / filename
        self._directory.mkdir(parents=True, exist_ok=True)
        self._prune(path)
        if path.is_symlink():
            raise ValueError("Replay archive must be a regular local file")
        values = json.loads(inputs)
        candle_bytes = canonical(values.pop("candles"))
        candle_hash = digest(candle_bytes)
        evaluation_policy = {"scalp": values["scalp"], "notional": values["notional"]}
        record = canonical(
            {
                "version": 1,
                "run_id": run_id,
                "iteration_id": iteration_id,
                "signal_id": iteration_id,
                "run_symbol_policy_hash": policy_hash,
                "policy_hash": digest(canonical(evaluation_policy)),
                "candle_hash": candle_hash,
                "inputs": values,
                "expected": expected,
            }
        )
        if len(record) + len(candle_bytes) > MAX_CAPTURE_BYTES:
            return {"replayable": False, "reason": "capture_size_limit"}
        key = digest(record)
        try:
            with closing(sqlite3.connect(path, timeout=0.1)) as db, db:
                db.execute("PRAGMA page_size = 4096")
                db.execute(f"PRAGMA max_page_count = {_MAX_PAGES}")
                db.execute("CREATE TABLE IF NOT EXISTS candles (hash TEXT PRIMARY KEY, data BLOB)")
                db.execute("CREATE TABLE IF NOT EXISTS captures (hash TEXT PRIMARY KEY, data BLOB)")
                db.execute(
                    "INSERT OR IGNORE INTO candles VALUES (?, ?)",
                    (candle_hash, zlib.compress(candle_bytes)),
                )
                db.execute(
                    "INSERT OR IGNORE INTO captures VALUES (?, ?)", (key, zlib.compress(record))
                )
        except sqlite3.Error as error:
            if getattr(error, "sqlite_errorcode", None) != sqlite3.SQLITE_FULL:
                raise
            return {"replayable": False, "reason": "run_storage_limit"}
        return {"replayable": True, "archive": filename, "sha256": key}


def load_capture(path: Path, key: str) -> dict[str, Any] | None:
    """Never creates a database and verifies both the decision and deduplicated chunk."""
    uri = path.resolve(strict=True).as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        row = db.execute("SELECT data FROM captures WHERE hash = ?", (key,)).fetchone()
        if row is None:
            return None
        payload = _unpack(row[0])
        if len(payload) > MAX_CAPTURE_BYTES or digest(payload) != key:
            raise ValueError("Capture integrity mismatch")
        record = json.loads(payload)
        row = db.execute(
            "SELECT data FROM candles WHERE hash = ?", (record["candle_hash"],)
        ).fetchone()
        if row is None:
            return None
        candles = _unpack(row[0])
        if (
            len(payload) + len(candles) > MAX_CAPTURE_BYTES
            or digest(candles) != record["candle_hash"]
        ):
            raise ValueError("Candle integrity mismatch")
        record["inputs"]["candles"] = json.loads(candles)
        return dict(record)
