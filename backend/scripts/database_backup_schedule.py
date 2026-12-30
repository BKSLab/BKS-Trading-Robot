"""Scheduled backups and freshness checks; reuse database_backup's safe dump/restore.

Only managed snapshots are rotated from hot/ to archive/. Nothing is deleted.
Both Task Scheduler's exit code and freshness.json expose missing/stale backups.
"""

import argparse
import hashlib
import json
import os
import re
import subprocess
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from scripts.database_backup import DatabaseTarget, backup


@dataclass(frozen=True)
class Policy:
    backup_directory: Path
    compose_project: str = "bks-trading-preview"
    compose_service: str = "db"
    database: str = "bks_trading_preview"
    backup_interval_minutes: int = 60
    freshness_minutes: int = 90
    rpo_minutes: int = 120
    retention_days: int = 7
    timeout_seconds: int = 300

    @classmethod
    def read(cls, path: Path) -> "Policy":
        values = json.loads(path.read_text(encoding="utf-8-sig"))
        values["backup_directory"] = Path(values["backup_directory"])
        policy = cls(**values)
        root = policy.backup_directory
        repository = Path(__file__).resolve().parents[2]
        if not root.is_absolute() or root.resolve().is_relative_to(repository):
            raise ValueError("Backup directory must be absolute and outside the repository.")
        if root.resolve() == Path(root.anchor):
            raise ValueError("Backup directory must be a dedicated directory.")
        for identifier in (policy.compose_project, policy.compose_service):
            if re.fullmatch(r"[a-z0-9][a-z0-9_.-]{0,62}", identifier) is None:
                raise ValueError("Invalid Compose project/service.")
        DatabaseTarget(database=policy.database).checked_database()
        numbers = (
            policy.backup_interval_minutes,
            policy.freshness_minutes,
            policy.rpo_minutes,
            policy.retention_days,
            policy.timeout_seconds,
        )
        if any(type(value) is not int or value < 1 for value in numbers):
            raise ValueError("Policy intervals must be positive integers.")
        if (
            not (policy.backup_interval_minutes < policy.freshness_minutes < policy.rpo_minutes)
            or policy.timeout_seconds > 3600
        ):
            raise ValueError("Expected backup interval < freshness threshold < RPO.")
        return policy

    @property
    def root(self) -> Path:
        return self.backup_directory.resolve()


def _write_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, suffix=".partial", delete=False
        ) as destination:
            temporary = Path(destination.name)
            json.dump(value, destination, indent=2)
            destination.write("\n")
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _event(policy: Policy, event: str, **values) -> None:
    policy.root.mkdir(parents=True, exist_ok=True)
    with (policy.root / "events.jsonl").open("a", encoding="utf-8") as output:
        output.write(
            json.dumps({"at": datetime.now(UTC).isoformat(), "event": event, **values}) + "\n"
        )


def _container(policy: Policy) -> str:
    result = subprocess.run(
        [
            "docker",
            "ps",
            "--filter",
            f"label=com.docker.compose.project={policy.compose_project}",
            "--filter",
            f"label=com.docker.compose.service={policy.compose_service}",
            "--format",
            "{{.ID}}",
        ],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    identifiers = result.stdout.split()
    if result.returncode or len(identifiers) != 1:
        raise RuntimeError("Expected exactly one running database for the configured project.")
    return identifiers[0]


def _snapshots(policy: Policy) -> list[tuple[datetime, Path, dict]]:
    snapshots = []
    for area in ("hot", "archive"):
        parent = policy.root / area
        if parent.is_symlink() or parent.resolve().parent != policy.root:
            raise ValueError("Snapshot directory must stay inside the backup directory.")
        for manifest in parent.glob("*/manifest.json"):
            folder = manifest.parent
            if folder.is_symlink() or manifest.is_symlink():
                continue
            try:
                value = json.loads(manifest.read_text(encoding="utf-8"))
                if (value["compose_project"], value["database"]) != (
                    policy.compose_project,
                    policy.database,
                ):
                    continue
                archive = folder / "database.dump"
                if archive.is_symlink() or archive.stat().st_size != value["size_bytes"]:
                    continue
                with archive.open("rb") as source:
                    if source.read(5) != b"PGDMP":
                        continue
                started = datetime.fromisoformat(value["started_at"])
                if started.tzinfo is None:
                    continue
                snapshots.append((started, folder, value))
            except (ValueError, KeyError, OSError, TypeError):
                continue
    return snapshots


def rotate(policy: Policy, now: datetime) -> int:
    """Move only complete managed snapshot directories; preserve every archive."""
    cold = policy.root / "archive"
    cold.mkdir(parents=True, exist_ok=True)
    moved = 0
    for started, folder, _ in _snapshots(policy):
        if folder.parent.name != "hot" or now - started < timedelta(days=policy.retention_days):
            continue
        destination = cold / folder.name
        # Verify resolved absolute source and destination before a directory move.
        if folder.resolve().parent != policy.root / "hot" or destination.resolve().parent != cold:
            raise ValueError("Retention move must stay inside the backup directory.")
        if destination.exists():
            raise FileExistsError("Archived snapshot already exists; neither copy was replaced.")
        folder.rename(destination)
        _event(policy, "archived", snapshot=folder.name)
        moved += 1
    return moved


def run_backup(policy: Policy) -> dict:
    started = datetime.now(UTC)
    folder = policy.root / "hot" / f"{started:%Y%m%dT%H%M%S%fZ}_{uuid4().hex}"
    # Validate managed roots before publishing anything or moving old snapshots.
    _snapshots(policy)
    folder.mkdir(parents=True, exist_ok=False)
    archive = folder / "database.dump"
    try:
        backup(DatabaseTarget(_container(policy), policy.database, policy.timeout_seconds), archive)
        with archive.open("rb") as source:
            checksum = hashlib.file_digest(source, "sha256").hexdigest()
        result = {
            "state": "ok",
            "compose_project": policy.compose_project,
            "database": policy.database,
            "started_at": started.isoformat(),
            "completed_at": datetime.now(UTC).isoformat(),
            "size_bytes": archive.stat().st_size,
            "sha256": checksum,
        }
        _write_json(folder / "manifest.json", result)
        _write_json(policy.root / "last-run.json", {**result, "snapshot": folder.name})
        _event(policy, "backup_completed", snapshot=folder.name, size_bytes=result["size_bytes"])
        result["archived_snapshots"] = rotate(policy, datetime.now(UTC))
        return result
    except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as error:
        failure = {
            "state": "error",
            "at": datetime.now(UTC).isoformat(),
            "error": type(error).__name__,
        }
        _write_json(policy.root / "last-run.json", failure)
        _event(policy, "backup_failed", error=type(error).__name__)
        raise


def check_freshness(policy: Policy, *, now: datetime | None = None) -> dict:
    now = now or datetime.now(UTC)
    snapshots = _snapshots(policy)
    latest = max(snapshots, key=lambda item: item[0]) if snapshots else None
    age = (now - latest[0]).total_seconds() if latest else None
    state = "missing" if latest is None else "ok"
    if age is not None and (age < -60 or age > policy.freshness_minutes * 60):
        state = "stale"
    result = {
        "state": state,
        "checked_at": now.isoformat(),
        "snapshot_age_seconds": age,
        "latest_snapshot": latest[1].name if latest else None,
        "freshness_minutes": policy.freshness_minutes,
        "rpo_minutes": policy.rpo_minutes,
        "rpo_exceeded": age is None or age < -60 or age > policy.rpo_minutes * 60,
    }
    _write_json(policy.root / "freshness.json", result)
    _event(policy, "freshness_checked", **result)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["run", "check", "validate"])
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args()
    try:
        policy = Policy.read(args.config)
        if args.action == "validate":
            result = {"state": "valid"}
        elif args.action == "run":
            result = run_backup(policy)
            check_freshness(policy)
        else:
            result = check_freshness(policy)
    except (OSError, RuntimeError, ValueError, TypeError, subprocess.TimeoutExpired) as error:
        # Never expose Docker output, environment values, DSNs, or raw exception text.
        parser.exit(1, f"{type(error).__name__}: backup automation failed; check events.jsonl.\n")
    print(json.dumps(result))
    if result["state"] in {"missing", "stale"}:
        parser.exit(2)


if __name__ == "__main__":
    main()
