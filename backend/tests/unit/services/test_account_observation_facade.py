"""The service facade supports a read-only port without exchange imports."""

from src.schemas.account_observation import AccountObservationResponse
from src.services.account_observation import AccountObservationService


class Backend:
    def __init__(self):
        self.view = AccountObservationResponse(enabled=True, status="starting")
        self.starts = self.stops = 0

    def snapshot(self):
        return self.view

    async def start(self):
        self.starts += 1

    async def stop(self):
        self.stops += 1


async def test_facade_forwards_lifecycle_and_clones_cached_state():
    backend = Backend()
    service = AccountObservationService(backend=backend)
    await service.start()
    first = service.snapshot()
    first.error_code = "caller-mutation"
    assert service.snapshot().error_code is None
    assert backend.starts == 1 and backend.stops == 0
    await service.stop()
    assert backend.stops == 1
    assert service.snapshot().execution_allowed is False


async def test_facade_defaults_remain_disabled_or_explicitly_unavailable():
    disabled = AccountObservationService()
    await disabled.start()
    await disabled.stop()
    assert disabled.snapshot().status == "disabled"
    unavailable = AccountObservationService(enabled=True)
    assert unavailable.snapshot().error_code == "OBSERVATION_KEYS_MISSING"
    assert unavailable.snapshot().execution_allowed is False
