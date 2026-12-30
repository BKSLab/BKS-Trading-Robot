import json
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from scripts import database_backup_schedule as schedule


@pytest.fixture
def policy(tmp_path):
    return schedule.Policy(backup_directory=tmp_path / "backups")


def snapshot(policy, name, started, *, area="hot", complete=True):
    folder = policy.root / area / name
    folder.mkdir(parents=True)
    content = b"PGDMP-preserved-test-archive"
    (folder / "database.dump").write_bytes(content)
    if complete:
        (folder / "manifest.json").write_text(
            json.dumps(
                {
                    "compose_project": policy.compose_project,
                    "database": policy.database,
                    "started_at": started.isoformat(),
                    "size_bytes": len(content),
                }
            )
        )
    return folder


def test_missing_incomplete_and_stale_backups_are_visible(policy):
    now = datetime.now(UTC)
    snapshot(policy, "partial", now, complete=False)
    assert schedule.check_freshness(policy, now=now)["state"] == "missing"
    snapshot(policy, "old", now - timedelta(minutes=91))
    result = schedule.check_freshness(policy, now=now)
    assert result["state"] == "stale"
    assert result["rpo_exceeded"] is False
    assert json.loads((policy.root / "freshness.json").read_text())["state"] == "stale"
    assert '"state": "stale"' in (policy.root / "events.jsonl").read_text()
    assert schedule.check_freshness(policy, now=now + timedelta(minutes=30))["rpo_exceeded"]


def test_freshness_uses_snapshot_start_and_rejects_corrupt_archives(policy):
    now = datetime.now(UTC)
    folder = snapshot(policy, "fresh", now - timedelta(minutes=59))
    assert schedule.check_freshness(policy, now=now)["state"] == "ok"
    (folder / "database.dump").write_bytes(b"invalid")
    assert schedule.check_freshness(policy, now=now)["state"] == "missing"


def test_retention_preserves_old_and_unmanaged_archives(policy):
    now = datetime.now(UTC)
    old = snapshot(policy, "old", now - timedelta(days=8))
    original = (old / "database.dump").read_bytes()
    fresh = snapshot(policy, "fresh", now)
    unknown = policy.root / "legacy.dump"
    unknown.write_bytes(b"existing operator archive")
    assert schedule.rotate(policy, now) == 1
    assert (policy.root / "archive" / "old" / "database.dump").read_bytes() == original
    assert not old.exists()
    assert fresh.exists()
    assert unknown.read_bytes() == b"existing operator archive"
    assert '"event": "archived"' in (policy.root / "events.jsonl").read_text()
    assert schedule.rotate(policy, now) == 0


def test_retention_never_overwrites_existing_archive(policy):
    now = datetime.now(UTC)
    old = snapshot(policy, "old", now - timedelta(days=8))
    retained = snapshot(policy, "old", now - timedelta(days=8), area="archive")
    with pytest.raises(FileExistsError):
        schedule.rotate(policy, now)
    assert (old / "database.dump").exists()
    assert (retained / "database.dump").exists()


def test_backup_reuses_existing_dump_and_publishes_manifest(policy, monkeypatch):
    targets = []

    def dump(target, destination):
        targets.append(target)
        destination.write_bytes(b"PGDMP-real-dump-owned-by-existing-tool")

    monkeypatch.setattr(schedule, "_container", lambda _: "preview123")
    monkeypatch.setattr(schedule, "backup", dump)
    result = schedule.run_backup(policy)
    assert targets == [schedule.DatabaseTarget("preview123", "bks_trading_preview", 300)]
    assert result["state"] == "ok"
    assert len(result["sha256"]) == 64
    assert schedule.check_freshness(policy)["state"] == "ok"
    # A second run adds a generation rather than replacing the first one.
    schedule.run_backup(policy)
    assert len(list((policy.root / "hot").glob("*/database.dump"))) == 2


def test_failed_backup_never_looks_fresh_or_logs_exception_text(policy, monkeypatch):
    def fail(*_):
        raise RuntimeError("sensitive-docker-output")

    monkeypatch.setattr(schedule, "_container", lambda _: "preview123")
    monkeypatch.setattr(schedule, "backup", fail)
    with pytest.raises(RuntimeError):
        schedule.run_backup(policy)
    assert schedule.check_freshness(policy)["state"] == "missing"
    assert json.loads((policy.root / "last-run.json").read_text())["state"] == "error"
    assert "sensitive-docker-output" not in (policy.root / "events.jsonl").read_text()


@pytest.mark.parametrize("identifiers", ["", "one\ntwo\n"])
def test_container_discovery_fails_closed_if_target_is_ambiguous(policy, monkeypatch, identifiers):
    commands = []

    def run(command, **kwargs):
        commands.append(command)
        return SimpleNamespace(returncode=0, stdout=identifiers)

    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(RuntimeError, match="exactly one"):
        schedule._container(policy)
    assert "label=com.docker.compose.project=bks-trading-preview" in commands[0]
    assert "label=com.docker.compose.service=db" in commands[0]


@pytest.mark.parametrize(
    "directory", ["relative/backups", str(Path(__file__).resolve().parents[3])]
)
def test_policy_refuses_relative_or_in_repository_archives(tmp_path, directory):
    config = tmp_path / "policy.json"
    config.write_text(json.dumps({"backup_directory": directory}))
    with pytest.raises(ValueError, match="outside the repository"):
        schedule.Policy.read(config)


def test_check_cli_returns_nonzero_for_missing_copy(policy, tmp_path, monkeypatch, capsys):
    config = tmp_path / "policy.json"
    config.write_text(json.dumps({"backup_directory": str(policy.root)}))
    monkeypatch.setattr("sys.argv", ["schedule", "check", "--config", str(config)])
    with pytest.raises(SystemExit) as exit_code:
        schedule.main()
    assert exit_code.value.code == 2
    assert json.loads(capsys.readouterr().out)["state"] == "missing"
