"""Join funnel observations to immutable context available at decision time."""

import argparse
import json
from datetime import datetime
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field
from src.domain.common import UtcDatetime


class SnapshotObservation(BaseModel):
    snapshot_id: int = Field(gt=0)
    symbols: list[str]
    as_of: UtcDatetime
    valid_until: UtcDatetime
    generated_at: UtcDatetime | None = None
    # First confirmed availability from a read, not the timestamp of a publication.
    available_at: UtcDatetime | None = None
    schema_version: str
    input_hash: str | None = None
    input_item_ids: list[int] = Field(default_factory=list)

    def eligible(self, at: datetime) -> bool:
        return (
            self.available_at is not None
            and self.generated_at is not None
            and self.as_of <= self.generated_at <= self.available_at <= at < self.valid_until
            and bool(self.input_hash)
        )


class FunnelObservation(BaseModel):
    iteration_id: str
    observed_at: UtcDatetime


class FunnelBar(BaseModel):
    symbol: str
    signal_bar_open_time: UtcDatetime
    observation: FunnelObservation | None


def join_context(
    bars: list[FunnelBar], snapshots: list[SnapshotObservation]
) -> list[dict[str, Any]]:
    by_id: dict[int, SnapshotObservation] = {}
    for snapshot in snapshots:
        previous = by_id.get(snapshot.snapshot_id)
        if previous is not None and previous != snapshot:
            raise ValueError("Conflicting evidence for the same immutable snapshot id")
        by_id[snapshot.snapshot_id] = snapshot

    result: list[dict[str, Any]] = []
    for bar in bars:
        observation = bar.observation
        row: dict[str, Any] = {
            "symbol": bar.symbol,
            "signal_bar_open_time": bar.signal_bar_open_time.isoformat(),
            "iteration_id": observation.iteration_id if observation else None,
            "observed_at": observation.observed_at.isoformat() if observation else None,
            "snapshot": None,
        }
        if observation is None:
            row["reason"] = "no_observed_poll"
        else:
            scoped = [snapshot for snapshot in by_id.values() if bar.symbol in snapshot.symbols]
            at = observation.observed_at
            eligible = [snapshot for snapshot in scoped if snapshot.eligible(at)]
            if not eligible:
                row["reason"] = (
                    "missing_availability_or_no_valid_context" if scoped else "no_context"
                )
            else:
                chosen = max(eligible, key=lambda item: (item.as_of, item.snapshot_id))
                row["snapshot"] = {
                    **chosen.model_dump(mode="json", exclude={"symbols"}),
                    "age_seconds": (at - chosen.as_of).total_seconds(),
                }
        result.append(row)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("funnel", type=Path, help="BTR-9 JSON with a bars array")
    parser.add_argument("snapshots", type=Path, help="JSON array with verified first-seen times")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    try:
        source = json.loads(args.funnel.read_text(encoding="utf-8"))
        raw_bars = source.get("bars") if isinstance(source, dict) else None
        matches = []
        if raw_bars:
            bars = [FunnelBar.model_validate(item) for item in raw_bars]
            snapshots = [
                SnapshotObservation.model_validate(item)
                for item in json.loads(args.snapshots.read_text(encoding="utf-8"))
            ]
            matches = join_context(bars, snapshots)
    except (OSError, ValueError, TypeError) as error:
        parser.error(str(error))
    matched = sum(row["snapshot"] is not None for row in matches)
    result = {
        "status": "joined" if raw_bars else "missing_observations",
        "rows": matches,
        "matched": matched,
        "coverage": matched / len(matches) if matches else None,
    }
    rendered = json.dumps(result, indent=2)
    if args.output is None:
        print(rendered)
    else:
        with args.output.open("x", encoding="utf-8") as output:
            output.write(rendered + "\n")
    return 0 if raw_bars else 2


if __name__ == "__main__":
    raise SystemExit(main())
