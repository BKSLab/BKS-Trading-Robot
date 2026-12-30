"""Create isolated local preview credentials without reading application secrets."""

import os
import secrets
from pathlib import Path

from src.services.auth import hash_password


def prepare(destination: Path) -> None:
    """Create the three private files once; never rotate an existing preview account."""
    destination.mkdir(parents=True, exist_ok=True)
    paths = [destination / name for name in ("db.env", "backend.env", "access.txt")]
    present = [path.exists() for path in paths]
    if all(present):
        print(f"Using existing preview configuration: {destination}")
        return
    if any(present):
        raise RuntimeError("Incomplete preview configuration; existing files were preserved.")

    database_password = secrets.token_urlsafe(32)
    password = secrets.token_urlsafe(18)
    database = (
        "POSTGRES_USER=bks_preview\n"
        f"POSTGRES_PASSWORD='{database_password}'\n"
        "POSTGRES_DB=bks_trading_preview\n"
    )
    backend = (
        database
        + "POSTGRES_HOST=db\nPOSTGRES_PORT=5432\n"
        + "AUTH_ADMIN_USERNAME=preview\n"
        + f"AUTH_ADMIN_PASSWORD_HASH='{hash_password(password)}'\n"
    )
    access = (
        "Local synthetic PAPER preview only\n"
        "URL: http://localhost:5173\n"
        "Username: preview\n"
        f"Password: {password}\n"
    )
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
    print(f"Prepared preview configuration: {destination}")
    print(f"Login credentials saved locally: {paths[2]}")


if __name__ == "__main__":
    prepare(Path(__file__).resolve().parents[2] / ".local" / "preview")
