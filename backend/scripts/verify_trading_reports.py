"""Verify archived report files without modifying or fetching them."""

import argparse
import hashlib
import json
import re
from pathlib import Path

_REPORT_PATH = re.compile(r"(?:REPORT\.md|summary\.json|data/[a-z0-9][a-z0-9-]*\.json)\Z")


def verify_manifest(manifest: Path) -> int:
    root = manifest.parent.resolve(strict=True)
    document = json.loads(manifest.read_text(encoding="utf-8"))
    files = document.get("files") if isinstance(document, dict) else None
    if (
        not isinstance(document, dict)
        or document.get("schema_version") != 1
        or not isinstance(files, dict)
        or not {"REPORT.md", "summary.json"}.issubset(files)
    ):
        raise ValueError(f"{manifest}: invalid manifest header or required files")
    for relative, expected in files.items():
        if not _REPORT_PATH.fullmatch(relative):
            raise ValueError(f"{manifest}: disallowed file path {relative!r}")
        artifact = root / relative
        if artifact.resolve() != artifact:
            raise ValueError(f"{artifact}: linked files and directories are disallowed")
        if not isinstance(expected, dict):
            raise ValueError(f"{artifact}: invalid manifest entry")
        digest = expected.get("sha256")
        size = expected.get("bytes")
        if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError(f"{artifact}: invalid SHA256 in manifest")
        if type(size) is not int or size < 0 or artifact.stat().st_size != size:
            raise ValueError(f"{artifact}: size differs from manifest")
        with artifact.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                raise ValueError(f"{artifact}: SHA256 differs from manifest")
    return len(files)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="directory containing trading run archives")
    args = parser.parse_args()
    try:
        manifests = sorted(args.root.glob("*/manifest.json"))
        if not manifests:
            raise ValueError(f"{args.root}: no run manifests found")
        for manifest in manifests:
            print(f"{manifest.parent.name}: {verify_manifest(manifest)} files passed")
    except (OSError, ValueError) as error:
        print(f"failed: {error}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
