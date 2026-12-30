"""Deterministic local observation mock; no SDK, network client or order method."""

from typing import Any

from src.domain.analysis import AnalysisInput, AnalysisResult


class MockAnalysisAdapter:
    """Count supplied evidence and report input health without directional inference."""

    async def analyze(self, context: AnalysisInput) -> dict[str, Any]:
        """Return the same observation for the same structured input."""
        payload = context.context
        enough = (
            payload is not None
            and payload.health.overall == "ok"
            and bool(payload.evidence or payload.aggregate_metrics)
        )
        evidence = (
            sorted({fact.id for fact in payload.evidence if fact.id is not None}) if payload else []
        )
        return AnalysisResult(
            status="mock_observation" if enough else "insufficient_data",
            as_of=context.as_of,
            valid_until=context.valid_until,
            summary=(
                f"MOCK ONLY: {len(evidence)} supplied evidence records. "
                "No language model, forecast or trading permission."
            ),
            evidence_ids=evidence,
            limitations=["mock_only", "llm_spec_required", "strategy_spec_required"]
            + ([] if enough else ["insufficient_data"]),
        ).model_dump(mode="json")
