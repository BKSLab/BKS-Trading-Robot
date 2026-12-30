"""Official mainnet WS endpoints with redirects and proxy discovery disabled."""

import logging

from websockets.asyncio.client import connect
from websockets.exceptions import InvalidStatus

from src.infrastructure.bybit.read_only import ReadOnlyBybitError


class OfficialReadOnlyConnect(connect):
    """Never authenticate at an address obtained from a redirect or env proxy."""

    def __init__(self, uri: str, *, ping_interval: float | None = None) -> None:
        if uri not in (
            "wss://stream.bybit.com/v5/private",
            "wss://stream.bybit.com/v5/public/spot",
        ):
            raise ReadOnlyBybitError("read_only_violation")
        quiet_logger = logging.Logger("bybit.read_only.ws", level=logging.CRITICAL + 1)
        super().__init__(
            uri,
            proxy=None,
            ping_interval=ping_interval,
            open_timeout=10,
            close_timeout=2,
            max_size=1_048_576,
            logger=quiet_logger,
        )

    def process_redirect(self, exc: Exception) -> Exception:
        category = (
            "redirect_rejected"
            if isinstance(exc, InvalidStatus) and 300 <= exc.response.status_code < 400
            else "transport_error"
        )
        return ReadOnlyBybitError(category)
