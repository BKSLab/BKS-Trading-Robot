"""Build the read-only scalp funnel from exported evidence or a historical summary."""

import argparse
import json
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field, ValidationError
from src.domain.autopilot import AutopilotIteration
from src.domain.scalp_funnel import (
    EntryEvidence,
    FunnelRun,
    ScheduleSkip,
    archived_funnel,
    build_funnel,
)


class FunnelInput(BaseModel):
    run: FunnelRun
    iterations: list[AutopilotIteration]
    entry_evidence: list[EntryEvidence] = Field(default_factory=list)
    scheduler_skips: list[ScheduleSkip] | None = None


def _schedule_log(path: Path, run: FunnelRun) -> list[ScheduleSkip]:
    result = []
    with path.open(encoding="utf-8") as contents:
        for line in contents:
            _, separator, payload = line.partition("scalp_schedule_skip ")
            if not separator:
                continue
            row = ScheduleSkip.model_validate_json(payload)
            if row.run_id == run.run_id:
                result.append(row)
    return result


def _read_report(args: argparse.Namespace) -> dict[str, Any]:
    if args.archived_summary:
        summary = json.loads(args.archived_summary.read_text(encoding="utf-8"))
        if not isinstance(summary, dict):
            raise ValueError("An archived summary must be an object.")
        return archived_funnel(summary)
    export = FunnelInput.model_validate_json(args.iteration_export.read_text(encoding="utf-8"))
    schedule = _schedule_log(args.schedule_log, export.run) if args.schedule_log else []
    if export.scheduler_skips is not None:
        schedule.extend(export.scheduler_skips)
    return build_funnel(
        export.run,
        export.iterations,
        export.entry_evidence,
        schedule if args.schedule_log or export.scheduler_skips is not None else None,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--archived-summary", type=Path)
    source.add_argument("--iteration-export", type=Path)
    parser.add_argument("--schedule-log", type=Path, help="Local logs for this run's scheduler.")
    parser.add_argument("--output", type=Path, help="Write JSON to this path instead of stdout.")
    args = parser.parse_args()
    if args.archived_summary and args.schedule_log:
        parser.error("--schedule-log requires --iteration-export")
    try:
        report = _read_report(args)
        result = json.dumps(report, ensure_ascii=False, indent=2) + "\n"
        if args.output:
            args.output.write_text(result, encoding="utf-8")
        else:
            print(result, end="")
    except ValidationError as error:
        parser.exit(2, f"Funnel input validation failed ({error.error_count()} errors).\n")
    except json.JSONDecodeError as error:
        parser.exit(2, f"Funnel input has invalid JSON at line {error.lineno}.\n")
    except (OSError, KeyError, TypeError, ValueError) as error:
        parser.exit(2, f"Funnel build failed: {error}.\n")


if __name__ == "__main__":
    main()
