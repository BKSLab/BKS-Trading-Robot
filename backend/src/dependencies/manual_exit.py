"""Explicit exit composition; service code depends only on repository ports."""

from decimal import Decimal
from typing import Annotated

from fastapi import Depends
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.settings import get_settings
from src.dependencies.db_session import SessionFactoryDep
from src.dependencies.trading import TradingRuntimeDep
from src.domain.common import TradingEnvironment
from src.infrastructure.persistence.repositories.manual_exit import (
    ExitQueuedTradingJournal,
    ManualExitRepository,
)
from src.services.ports.manual_exit import ManualExitRepositoryFactory
from src.services.ports.runtime import TradingJournalFactory
from src.services.trading.manual_exit import ManualExitProjector, ManualExitService


def exit_journal(
    cycle_id: str,
    command_id: str,
    quantity_step: Decimal | None = None,
    *,
    environment: TradingEnvironment = "paper",
) -> TradingJournalFactory:
    def factory(session: AsyncSession) -> ExitQueuedTradingJournal:
        return ExitQueuedTradingJournal(
            session,
            cycle_id=cycle_id,
            command_id=command_id,
            environment=environment,
            quantity_step=quantity_step,
        )

    return factory


def exit_repository(environment: TradingEnvironment) -> ManualExitRepositoryFactory:
    def factory(session: AsyncSession) -> ManualExitRepository:
        return ManualExitRepository(session, environment)

    return factory


def get_manual_exit(sessions: SessionFactoryDep, runtime: TradingRuntimeDep) -> ManualExitService:
    settings = get_settings()
    repositories = exit_repository(runtime.environment)
    return ManualExitService(
        sessions,
        repositories,
        lambda cycle, command, step: exit_journal(
            cycle, command, step, environment=runtime.environment
        ),
        runtime,
        command_limit=settings.trading.bulk_command_limit,
        projector=ManualExitProjector(sessions, repositories),
    )


ManualExitDep = Annotated[ManualExitService, Depends(get_manual_exit)]
