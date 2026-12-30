"""Replay one recorded scalp decision against its frozen inputs, offline."""

import argparse
import json
import sqlite3
import zlib
from decimal import Decimal
from pathlib import Path
from typing import Any

from src.domain.scalp_replay import ScalpReplayInputs, canonical, digest
from src.infrastructure.persistence.scalp_replay import load_capture


def replay_capture(record: dict[str, Any], comparison: Decimal | None = None) -> dict[str, Any]:
    if record.get("version") != 1 or record.get("inputs", {}).get("version") != 1:
        return {"status": "unsupported_version"}
    data = ScalpReplayInputs.model_validate(record["inputs"])
    observed = record["expected"]
    if data.symbol != observed["features"].get("symbol"):
        raise ValueError("capture symbol and recorded decision disagree")
    settings = {"scalp": data.scalp, "notional": str(data.notional)}
    if digest(canonical(settings)) != record.get("policy_hash"):
        raise ValueError("capture and frozen numerical policy disagree")
    baseline = data.evaluate().model_dump(mode="json")
    fields = [name for name, value in baseline.items() if observed.get(name) != value]
    result: dict[str, Any] = {
        "status": "decision_mismatch" if fields else "exact_match",
        "iteration_id": record["iteration_id"],
        "symbol": data.symbol,
        "policy_hash": record["policy_hash"],
        "run_symbol_policy_hash": record["run_symbol_policy_hash"],
        "signal_bar_open_time": baseline["features"].get("signal_bar_open_time"),
        "flow_continuity": data.flow_continuity,
        "mismatched_fields": fields,
        "baseline": baseline,
    }
    if comparison is not None and not fields:
        result["counterfactual"] = {
            "impulse_volume_multiple": str(comparison),
            "decision": data.evaluate(impulse_volume_multiple=comparison).model_dump(mode="json"),
        }
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("sha256")
    parser.add_argument("--compare-impulse-volume-multiple", type=Decimal)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    try:
        record = load_capture(args.archive, args.sha256)
        result = (
            {"status": "missing_evidence"}
            if record is None
            else replay_capture(record, args.compare_impulse_volume_multiple)
        )
    except FileNotFoundError:
        result = {"status": "missing_evidence"}
    except (ValueError, KeyError, TypeError, sqlite3.Error, zlib.error):
        result = {"status": "invalid_capture"}
    rendered = json.dumps(result, indent=2, ensure_ascii=False) + "\n"
    if args.output is None:
        print(rendered, end="")
    else:
        with args.output.open("x", encoding="utf-8") as output:
            output.write(rendered)
    return 0 if result["status"] == "exact_match" else 2


if __name__ == "__main__":
    raise SystemExit(main())
