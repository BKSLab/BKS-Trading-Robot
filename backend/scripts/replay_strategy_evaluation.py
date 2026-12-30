"""Replay an experimental strategy observation without network or account access."""

import argparse
import json
import sqlite3
import zlib
from pathlib import Path
from typing import Any

from src.core.scalping_settings import ScalpSettings
from src.core.strategy_settings import StrategyResearchSettings
from src.domain.strategies.contracts import StrategyContext
from src.infrastructure.persistence.strategy_replay import load_strategy_capture
from src.services.strategy_evaluation import evaluate_snapshot


def replay(path: Path, key: str) -> dict[str, Any]:
    """Compare all recorded decisions with the current evaluator on exact inputs."""
    record = load_strategy_capture(path, key)
    if record is None:
        return {"status": "missing_capture"}
    snapshot = StrategyContext.model_validate(record["snapshot"])
    policy = StrategyResearchSettings(_env_file=None, **record["policy"])
    old = record.get("legacy_policy")
    legacy = ScalpSettings(_env_file=None, **old) if old is not None else None
    evaluated = evaluate_snapshot(
        snapshot,
        policy,
        orderbook_only=record["orderbook_only"],
        selected=tuple(record["selected"]),
        legacy_policy=legacy,
    )
    decisions = [row.model_dump(mode="json") for row in evaluated]
    return {
        "status": "exact_match" if decisions == record["expected"] else "decision_mismatch",
        "decisions": decisions,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("sha256")
    args = parser.parse_args()
    try:
        report = replay(args.archive, args.sha256)
    except (OSError, ValueError, sqlite3.Error, zlib.error) as error:
        parser.error(str(error))
    print(json.dumps(report, ensure_ascii=False))
    if report["status"] != "exact_match":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
