"""Recover one proved existing DEMO cleanup exit; default dry-run never writes rows.

Run as a module inside the configured DEMO backend. Requires paused demo entries,
explicit IDs, the immutable incident report and its independently reviewed SHA256.
No exchange client is constructed and no trading/risk settings are changed.
"""

import argparse
import asyncio
import json
import logging
import os
from decimal import Decimal
from pathlib import Path

from pydantic_settings import SettingsConfigDict
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from src.core.settings import DBSettings
from src.exceptions import DomainValidationError
from src.infrastructure.persistence.recover_demo_exit import RecoveryEvidence, recover_demo_exit


class _ProcessDatabaseSettings(DBSettings):
    model_config = SettingsConfigDict(env_file=None, extra="ignore")


async def run(args: argparse.Namespace) -> dict[str, object]:
    if os.environ.get("TRADING_MODE") != "demo":
        raise DomainValidationError("DEMO_ENVIRONMENT_REQUIRED")
    evidence = RecoveryEvidence.from_report(
        args.evidence_file,
        sha256=args.evidence_sha256,
        cycle_id=args.cycle_id,
        exit_intent_id=args.exit_intent_id,
        expected_remaining=args.expected_remaining,
    )
    # Only explicit process database settings; never load .env or any exchange credentials.
    engine = create_async_engine(_ProcessDatabaseSettings().database_url, pool_pre_ping=True)
    try:
        result = await recover_demo_exit(
            async_sessionmaker(engine, expire_on_commit=False),
            evidence,
            apply=args.apply,
        )
        return result.as_dict()
    finally:
        await engine.dispose()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cycle-id", required=True)
    parser.add_argument("--exit-intent-id", required=True)
    parser.add_argument("--evidence-file", required=True, type=Path)
    parser.add_argument("--evidence-sha256", required=True)
    parser.add_argument("--expected-remaining", required=True, type=Decimal)
    parser.add_argument(
        "--apply", action="store_true", help="Persist the reviewed recovery allocation."
    )
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    try:
        value = asyncio.run(run(args))
    except DomainValidationError as error:
        print(json.dumps({"status": "refused", "reason": error.detail}))
        return 2
    except Exception as error:
        # Database URLs, credentials, raw evidence and driver errors never reach the CLI output.
        print(json.dumps({"status": "error", "error_type": type(error).__name__}))
        return 1
    print(json.dumps(value, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
