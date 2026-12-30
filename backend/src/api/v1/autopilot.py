"""Explicit administrator controls; only configured DEMO may start trading."""

from fastapi import APIRouter

from src.core.clock import system_utc_now
from src.core.settings import get_settings
from src.dependencies.auth import AdminDep, MutationAdminDep
from src.dependencies.autopilot import AutopilotDep
from src.dependencies.trading import TradingRuntimeDep
from src.schemas.autopilot import AutopilotStatusResponse
from src.services.autopilot import AutopilotService
from src.services.runtime import TradingRuntime

router = APIRouter(prefix="/api/v1/autopilot", tags=["autopilot"])


async def _status(service: AutopilotService, runtime: TradingRuntime) -> AutopilotStatusResponse:
    return AutopilotStatusResponse(
        configured=service.configured,
        environment=get_settings().bybit.trading_mode.value,
        runtime_ready=runtime.is_ready,
        supervision_active=service.supervision_active,
        selector_ready=service.selector_ready,
        policy=service.policy(),
        control=await service.control(),
        iterations=await service.history(),
        received_at=system_utc_now(),
    )


@router.get("", response_model=AutopilotStatusResponse, operation_id="getAutopilotStatus")
async def get_status(
    admin: AdminDep, service: AutopilotDep, runtime: TradingRuntimeDep
) -> AutopilotStatusResponse:
    return await _status(service, runtime)


@router.post("/start", response_model=AutopilotStatusResponse, operation_id="startDemoAutopilot")
async def start(
    admin: MutationAdminDep, service: AutopilotDep, runtime: TradingRuntimeDep
) -> AutopilotStatusResponse:
    await service.start(actor=admin.username)
    return await _status(service, runtime)


@router.post("/pause", response_model=AutopilotStatusResponse, operation_id="pauseDemoAutopilot")
async def pause(
    admin: MutationAdminDep, service: AutopilotDep, runtime: TradingRuntimeDep
) -> AutopilotStatusResponse:
    await service.command("pause", actor=admin.username)
    return await _status(service, runtime)


@router.post("/resume", response_model=AutopilotStatusResponse, operation_id="resumeDemoAutopilot")
async def resume(
    admin: MutationAdminDep, service: AutopilotDep, runtime: TradingRuntimeDep
) -> AutopilotStatusResponse:
    await service.command("resume", actor=admin.username)
    return await _status(service, runtime)


@router.post("/stop", response_model=AutopilotStatusResponse, operation_id="stopDemoAutopilot")
async def stop(
    admin: MutationAdminDep, service: AutopilotDep, runtime: TradingRuntimeDep
) -> AutopilotStatusResponse:
    await service.command("stop", actor=admin.username)
    return await _status(service, runtime)
