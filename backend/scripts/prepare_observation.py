"""Prepare an isolated real-market PAPER deployment; never copy exchange secrets."""

import argparse
import os
import secrets
from pathlib import Path

from dotenv import dotenv_values
from src.services.auth import hash_password

ROOT = Path(__file__).resolve().parents[2]


def prepare(destination: Path, *, preview_env: Path | None = None) -> None:
    """Keep existing files and optionally reuse only the established admin hash."""
    paths = [destination / name for name in ("db.env", "backend.env", "access.txt")]
    present = [path.exists() for path in paths]
    if all(present):
        print(f"Using existing observation configuration: {destination}")
        return
    if any(present):
        raise RuntimeError("Incomplete observation configuration; existing files were preserved.")

    password = None
    if preview_env is not None:
        previous = dotenv_values(preview_env, interpolate=False)
        username = previous.get("AUTH_ADMIN_USERNAME")
        password_hash = previous.get("AUTH_ADMIN_PASSWORD_HASH")
        if not username or not password_hash:
            raise RuntimeError("Preview administrator credentials are unavailable.")
        access = (
            "Real Bybit account observation; PAPER execution, exchange commands disabled\n"
            "URL: http://localhost:5174\n"
            "Use the existing preview administrator login/password.\n"
            "Original credentials: .local/preview/access.txt\n"
        )
    else:
        username = "observer"
        password = secrets.token_urlsafe(18)
        password_hash = hash_password(password)
        access = (
            "Real Bybit account observation; PAPER execution, exchange commands disabled\n"
            "URL: http://localhost:5174\n"
            f"Username: {username}\nPassword: {password}\n"
        )
    # Values from another file are configuration data, never extra env lines.
    if any(
        "\n" in value or "\r" in value or "'" in value
        for value in (
            username,
            password_hash,
        )
    ):
        raise RuntimeError("Administrator configuration contains unsupported characters.")
    database = (
        "POSTGRES_USER=bks_observation\n"
        f"POSTGRES_PASSWORD='{secrets.token_urlsafe(32)}'\n"
        "POSTGRES_DB=bks_trading_observation\n"
    )
    backend = (
        database + "POSTGRES_HOST=db\nPOSTGRES_PORT=5432\n"
        f"AUTH_ADMIN_USERNAME='{username}'\nAUTH_ADMIN_PASSWORD_HASH='{password_hash}'\n"
    )
    destination.mkdir(parents=True, exist_ok=True)
    created = []
    try:
        for path, content in zip(paths, (database, backend, access), strict=True):
            descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            created.append(path)
            with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
                stream.write(content)
    except BaseException:
        for path in created:
            path.unlink(missing_ok=True)
        raise
    print(f"Prepared observation configuration: {destination}")
    print(f"Access details saved locally: {paths[2]}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reuse-preview-auth", action="store_true")
    args = parser.parse_args()
    try:
        prepare(
            ROOT / ".local" / "observation",
            preview_env=ROOT / ".local" / "preview" / "backend.env"
            if args.reuse_preview_auth
            else None,
        )
    except Exception as error:
        parser.exit(1, f"{type(error).__name__}: observation preparation failed.\n")
