"""Custom-format PostgreSQL backup and restore into a NEW database only.

Credentials are consumed inside the database container and never printed or
passed through host command arguments. Restore never drops/replaces a database.
"""

import argparse
import os
import re
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class DatabaseTarget:
    container: str | None = None
    database: str | None = None
    timeout: int = 300

    def prefix(self, *, interactive: bool = False) -> list[str]:
        if self.container is not None:
            if re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}", self.container) is None:
                raise ValueError("Invalid container identifier.")
            return ["docker", "exec", *(["-i"] if interactive else []), self.container]
        project = Path(__file__).resolve().parents[2]
        return ["docker", "compose", "--project-directory", str(project), "exec", "-T", "db"]

    def checked_database(self) -> str:
        if self.database is None:
            return ""
        if re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", self.database) is None:
            raise ValueError("Database name must be a lowercase SQL identifier.")
        return self.database


_AUTH = 'export PGPASSWORD="$POSTGRES_PASSWORD"; '
_DUMP = _AUTH + 'exec pg_dump -U "$POSTGRES_USER" -d "${1:-$POSTGRES_DB}" -Fc --no-owner --no-acl'
_CREATE = _AUTH + 'exec psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres -c "$1"'
_RESTORE = _AUTH + 'exec pg_restore -U "$POSTGRES_USER" --no-owner --no-acl --exit-on-error -d "$1"'


def backup(target: DatabaseTarget, destination: Path) -> None:
    """Write a complete archive atomically; refuse to overwrite an existing file."""
    database = target.checked_database()
    destination = destination.resolve()
    if destination.exists():
        raise FileExistsError("Backup destination already exists.")
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=destination.parent, suffix=".partial", delete=False
        ) as archive:
            temporary = Path(archive.name)
            result = subprocess.run(
                [*target.prefix(), "sh", "-c", _DUMP, "sh", database],
                stdout=archive,
                stderr=subprocess.PIPE,
                timeout=target.timeout,
                check=False,
            )
        if result.returncode or temporary.stat().st_size == 0:
            raise RuntimeError(
                "pg_dump failed; archive was not published. Check database/container access."
            )
        # Same-directory hard link publishes a complete archive atomically and
        # exclusively on NTFS/POSIX; an existing destination is never replaced.
        os.link(temporary, destination)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def restore_new(target: DatabaseTarget, archive: Path) -> None:
    """Create a separate database, then restore; existing databases are refused by CREATE."""
    database = target.checked_database()
    if not database or database in {"postgres", "template0", "template1"}:
        raise ValueError("Restore requires an explicit new non-system database name.")
    archive = archive.resolve(strict=True)
    if not archive.is_file() or archive.stat().st_size == 0:
        raise ValueError("Expected a nonempty backup archive.")
    created = subprocess.run(
        [*target.prefix(), "sh", "-c", _CREATE, "sh", f'CREATE DATABASE "{database}"'],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        timeout=target.timeout,
        check=False,
    )
    if created.returncode:
        raise RuntimeError(
            "New database creation failed; existing databases are never overwritten."
        )
    with archive.open("rb") as source:
        result = subprocess.run(
            [*target.prefix(interactive=True), "sh", "-c", _RESTORE, "sh", database],
            stdin=source,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            timeout=target.timeout,
            check=False,
        )
    if result.returncode:
        raise RuntimeError(
            "Restore failed; the separate target database was retained for inspection."
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["backup", "restore-new"])
    parser.add_argument("archive", type=Path)
    parser.add_argument(
        "--container", help="Optional explicit PostgreSQL container; default Compose db."
    )
    parser.add_argument(
        "--database", help="Backup source or NEW restore target; never a DSN/password."
    )
    parser.add_argument("--timeout", type=int, default=300)
    args = parser.parse_args()
    if not 1 <= args.timeout <= 3600:
        parser.error("timeout must be between 1 and 3600 seconds")
    target = DatabaseTarget(args.container, args.database, args.timeout)
    try:
        if args.action == "backup":
            backup(target, args.archive)
        else:
            restore_new(target, args.archive)
    except (ValueError, RuntimeError, OSError, subprocess.TimeoutExpired) as error:
        parser.exit(1, f"{type(error).__name__}: operation failed; no credentials are printed.\n")
    print(f"{args.action}: completed")


if __name__ == "__main__":
    main()
