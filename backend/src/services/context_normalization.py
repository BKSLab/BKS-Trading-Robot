"""Atomic normalization, source corrections and conservative lexical story clustering."""

import asyncio
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from datetime import timedelta

from src.domain.context.clustering import content_novelty, same_story
from src.domain.context.normalization import NormalizationError, normalize_item
from src.domain.context.pipeline import ContextPolicy, NormalizationReport
from src.services.ports.context_pipeline import ContextPipelineRepository

PipelineRepositoryFactory = Callable[[], AbstractAsyncContextManager[ContextPipelineRepository]]


class EventNormalizationService:
    """Replay a bounded raw batch without duplicate revisions or lost history."""

    def __init__(self, repositories: PipelineRepositoryFactory, policy: ContextPolicy) -> None:
        self._repositories, self._policy = repositories, policy

    async def normalize_pending(self) -> NormalizationReport:
        """Commit parsed status together with revisions/evidence/metrics/outbox."""
        report = NormalizationReport()
        async with self._repositories() as repository:
            await repository.lock_normalization()
            sources = {source.id: source for source in await repository.sources()}
            for raw in await repository.pending_raw(self._policy.normalization_batch_size):
                assert raw.id is not None
                try:
                    item = await asyncio.to_thread(normalize_item, raw, sources[raw.source_id])
                except (NormalizationError, ValueError, KeyError) as error:
                    code = (
                        str(error)
                        if isinstance(error, NormalizationError)
                        else "invalid_source_data"
                    )
                    await repository.mark_raw(raw.id, code[:128])
                    report.failed += 1
                    continue
                if item.event is not None:
                    window_start = raw.fetched_at - timedelta(
                        hours=self._policy.cluster_window_hours
                    )
                    existing = await repository.find_event(item, window_start)
                    if existing is None and item.event.event_type != "macro_scheduled":
                        candidates = await repository.events_as_of(
                            raw.fetched_at,
                            since=window_start,
                            limit=self._policy.cluster_candidate_limit + 1,
                        )
                        matches = [
                            candidate
                            for candidate in candidates
                            if candidate.language == item.language
                            and not any(
                                fact.source_id == raw.source_id for fact in candidate.evidence
                            )
                            and same_story(item.event, candidate.event, self._policy)
                        ]
                        # Two plausible stories are insufficient grounds to choose one.
                        if (
                            len(candidates) <= self._policy.cluster_candidate_limit
                            and len(matches) == 1
                        ):
                            existing = matches[0]
                    if existing is not None:
                        event = item.event
                        same_source = any(
                            evidence.source_id == raw.source_id for evidence in existing.evidence
                        )
                        item = item.model_copy(
                            update={
                                "novelty_score": (
                                    content_novelty(existing.event, event)
                                    if existing.evidence
                                    else item.novelty_score
                                ),
                                "novelty_input_item_ids": existing.raw_item_ids,
                            }
                        )
                        # A secondary copy never changes a verified primary fact.
                        if not item.primary and (existing.primary or not same_source):
                            event = existing.event.model_copy()
                            item = item.model_copy(update={"primary": existing.primary})
                        elif (
                            item.primary
                            and same_source
                            and existing.fingerprint != item.fingerprint
                            and event.status != "retracted"
                        ):
                            event = event.model_copy(update={"status": "corrected"})
                        event = event.model_copy(
                            update={
                                "id": existing.event.id,
                                "observed_at": min(existing.event.observed_at, event.observed_at),
                                "cluster_id": existing.event.cluster_id,
                                # Copies are evidence, not independent confirmations.
                                "source_count": 1,
                            }
                        )
                        item = item.model_copy(update={"event": event})
                    event_id = await repository.project_item(item)
                    if event_id is not None:
                        report.event_ids.append(event_id)
                else:
                    await repository.project_item(item)
                report.processed += 1
            await repository.commit()
        report.event_ids = sorted(set(report.event_ids))
        return report
