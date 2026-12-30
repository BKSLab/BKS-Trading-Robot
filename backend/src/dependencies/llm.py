"""Private LLM service dependency; the lifespan owns all provider resources."""

from typing import Annotated, cast

from fastapi import Depends, Request

from src.core.settings import get_settings
from src.dependencies.db_session import SessionFactoryDep
from src.domain.llm import LlmEnvironment
from src.infrastructure.llm.runner import configuration_hash, prompt_registry
from src.infrastructure.persistence.repositories.llm import LlmRepository
from src.services.llm import LlmService


def get_llm_service(request: Request, sessions: SessionFactoryDep) -> LlmService:
    """Use the injected runtime, or compose a reader without constructing an HTTP client."""
    service = getattr(request.app.state, "llm_service", None)
    if service is not None:
        return cast(LlmService, service)
    settings = get_settings()
    return LlmService(
        sessions,
        settings.llm,
        repository_factory=LlmRepository,
        environment=cast(LlmEnvironment, settings.bybit.trading_mode.value),
        registry=prompt_registry(settings.llm),
        configuration_hash=configuration_hash(settings.llm),
    )


LlmServiceDep = Annotated[LlmService, Depends(get_llm_service)]
