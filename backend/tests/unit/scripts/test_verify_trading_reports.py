import hashlib
import json

import pytest
from scripts.verify_trading_reports import verify_manifest


def test_verification_fails_on_changed_and_missing_evidence(tmp_path):
    files = {
        "REPORT.md": b"report",
        "summary.json": b"{}",
        "data/verification.json": b"{}",
    }
    for relative, content in files.items():
        path = tmp_path / relative
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(content)
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "files": {
                    path: {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}
                    for path, data in files.items()
                },
            }
        ),
        encoding="utf-8",
    )
    assert verify_manifest(manifest) == 3

    path = tmp_path / "data/verification.json"
    path.write_bytes(b"[]")
    with pytest.raises(ValueError, match="SHA256 differs"):
        verify_manifest(manifest)
    path.unlink()
    with pytest.raises(FileNotFoundError):
        verify_manifest(manifest)


@pytest.mark.parametrize("path", ["../evidence.json", "data/../evidence.json", "C:/outside.json"])
def test_verification_rejects_paths_outside_the_archive(tmp_path, path):
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps({"schema_version": 1, "files": {path: {}, "REPORT.md": {}, "summary.json": {}}}),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="disallowed file path"):
        verify_manifest(manifest)
