"""Prepare isolated demo credentials and database without copying live secrets.

    python -m scripts.prepare_demo --reuse-preview-auth

Only BYBIT_DEMO_API_KEY/BYBIT_DEMO_API_SECRET are selected from backend/.env.
No exchange requests are made. Existing configuration is never overwritten.
"""

import argparse
import os
import secrets
from pathlib import Path

from dotenv import dotenv_values
from src.services.auth import hash_password

ROOT = Path(__file__).resolve().parents[2]


def prepare(
    destination: Path,
    *,
    credentials_env: Path,
    preview_env: Path | None = None,
) -> None:
    paths = [destination / name for name in ("db.env", "backend.env", "access.txt")]
    present = [path.exists() for path in paths]
    if all(present):
        print(f"Using existing demo configuration: {destination}")
        return
    if any(present):
        raise RuntimeError("Incomplete demo configuration; existing files were preserved.")

    source = dotenv_values(credentials_env, interpolate=False)
    api_key = source.get("BYBIT_DEMO_API_KEY")
    api_secret = source.get("BYBIT_DEMO_API_SECRET")
    if not api_key or not api_key.strip() or not api_secret or not api_secret.strip():
        raise RuntimeError("Separate BYBIT_DEMO_API_KEY/BYBIT_DEMO_API_SECRET are required.")

    if preview_env is not None:
        previous = dotenv_values(preview_env, interpolate=False)
        username = previous.get("AUTH_ADMIN_USERNAME")
        password_hash = previous.get("AUTH_ADMIN_PASSWORD_HASH")
        if not username or not password_hash:
            raise RuntimeError("Preview administrator credentials are unavailable.")
        access = (
            "Bybit DEMO only; manually controlled orders, max 10 USDT, no margin\n"
            "URL: http://localhost:5175\n"
            "Use the existing preview administrator login/password.\n"
            "Original credentials: .local/preview/access.txt\n"
        )
    else:
        username = "demo"
        password = secrets.token_urlsafe(18)
        password_hash = hash_password(password)
        access = (
            "Bybit DEMO only; manually controlled orders, max 10 USDT, no margin\n"
            "URL: http://localhost:5175\n"
            f"Username: {username}\nPassword: {password}\n"
        )
    # Selected values are configuration data, never extra env-file directives.
    if any(
        "\n" in value or "\r" in value or "'" in value
        for value in (username, password_hash, api_key, api_secret)
    ):
        raise RuntimeError("Demo configuration contains unsupported characters.")

    database = (
        "POSTGRES_USER=bks_demo\n"
        f"POSTGRES_PASSWORD='{secrets.token_urlsafe(32)}'\n"
        "POSTGRES_DB=bks_trading_demo\n"
    )
    backend = (
        database + "POSTGRES_HOST=db\nPOSTGRES_PORT=5432\n"
        f"AUTH_ADMIN_USERNAME='{username}'\nAUTH_ADMIN_PASSWORD_HASH='{password_hash}'\n"
        f"BYBIT_DEMO_API_KEY='{api_key}'\nBYBIT_DEMO_API_SECRET='{api_secret}'\n"
    )
    destination.mkdir(parents=True, exist_ok=True)
    created: list[Path] = []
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
    print(f"Prepared demo configuration: {destination}")
    print(f"Access details saved locally: {paths[2]}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reuse-preview-auth", action="store_true")
    args = parser.parse_args()
    try:
        prepare(
            ROOT / ".local" / "demo",
            credentials_env=ROOT / "backend" / ".env",
            preview_env=ROOT / ".local" / "preview" / "backend.env"
            if args.reuse_preview_auth
            else None,
        )
    except Exception as error:
        parser.exit(1, f"{type(error).__name__}: demo preparation failed.\n")
