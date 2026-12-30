"""Background proofs for the bounded single-symbol DEMO admission path."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from time import monotonic_ns
from typing import TYPE_CHECKING, Protocol

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.domain.market.models import Instrument
from src.domain.trading.dust import DustSnapshot
from src.domain.trading.models import AssetBalance, FeeRate
from src.services.instrument_service import InstrumentService
from src.services.ports.bybit import BybitAccountGateway

if TYPE_CHECKING:
    from src.services.trading.manual_exit import BoundedDustService, DustEvidence

_FILTER_AGE = timedelta(seconds=30)
ACCOUNT_MAX_AGE_SECONDS = 2.0


@dataclass(frozen=True)
class JournalRevision:
    version: int
    queued_buy_link: str | None

    def covers(self, verified: JournalRevision, own_order_link_id: str | None) -> bool:
        return self.version == verified.version or (
            own_order_link_id is not None
            and own_order_link_id == self.queued_buy_link
            and self.version == verified.version + 1
        )


class RevisionReader(Protocol):
    async def __call__(self, session: AsyncSession, *, lock: bool = False) -> JournalRevision: ...


@dataclass(frozen=True)
class _JournalProof:
    revision: JournalRevision
    evidence: DustEvidence
    excluded_link: str | None


@dataclass(frozen=True)
class _AccountProof:
    revision: JournalRevision
    balances: tuple[AssetBalance, ...]
    fee: FeeRate
    observed_at: datetime
    observed_ns: int


@dataclass(frozen=True)
class AdmissionSnapshot:
    revision: int
    instrument: Instrument
    dust: DustSnapshot
    balances: tuple[AssetBalance, ...]
    fee: FeeRate
    account_at: datetime
    account_ns: int
    dust_is_current: Callable[[], bool]


class AdmissionSnapshotUnavailable(Exception):
    """An admission proof is missing, old, or superseded by a journal write."""


class DemoAdmissionSnapshots:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        revision_reader: RevisionReader,
        pending_buy_reader: Callable[[AsyncSession], Awaitable[str | None]],
        dust: BoundedDustService,
        instruments: InstrumentService,
        *,
        symbol: str,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._sessions, self._revision = sessions, revision_reader
        self._pending_buy = pending_buy_reader
        self._dust, self._instruments, self._utc_now = dust, instruments, utc_now
        self.symbol = symbol
        self._journal: _JournalProof | None = None
        self._account: _AccountProof | None = None

    async def _current_revision(self) -> JournalRevision:
        async with self._sessions() as session:
            return await self._revision(session)

    async def current_version(self, session: AsyncSession | None = None) -> int:
        version = (
            await self._current_revision() if session is None else await self._revision(session)
        )
        return version.version

    async def refresh_journal(self) -> None:
        current = await self._current_revision()
        if self._journal is None or self._journal.revision != current:
            async with self._sessions() as session:
                queued_link = await self._pending_buy(session)
            evidence = await self._dust.collect(exclude_order_link_id=queued_link)
            if await self._current_revision() == current:
                self._journal = _JournalProof(current, evidence, queued_link)
        for symbol in self._required_symbols():
            if self._instruments.current(symbol, max_age=_FILTER_AGE / 2) is None:
                await self._instruments.refresh()
                break

    def _required_symbols(self) -> set[str]:
        symbols = {self.symbol}
        if self._journal is not None:
            symbols.update(candidate.symbol for candidate in self._journal.evidence.candidates)
        return symbols

    async def refresh_account(self, gateway: BybitAccountGateway) -> None:
        before = await self._current_revision()
        # Take the age from request start. A slow response cannot make an older
        # wallet observation look recent, and failures immediately clear the proof.
        started_at, started_ns = self._utc_now(), monotonic_ns()
        try:
            balances, fee = await asyncio.gather(gateway.balances(), gateway.fee_rate(self.symbol))
            if (
                fee.symbol != self.symbol
                or fee.environment not in (None, "demo")
                or any(item.environment not in (None, "demo") for item in balances)
            ):
                raise AdmissionSnapshotUnavailable("account_scope")
            if await self._current_revision() == before:
                self._account = _AccountProof(before, tuple(balances), fee, started_at, started_ns)
        except Exception:
            self._account = None
            raise

    async def read(
        self, session: AsyncSession, *, exclude_order_link_id: str | None, since: datetime
    ) -> AdmissionSnapshot:
        current = await self._revision(session, lock=True)
        journal, account = self._journal, self._account
        if journal is None or not current.covers(journal.revision, exclude_order_link_id):
            raise AdmissionSnapshotUnavailable("dust_revision")
        if journal.excluded_link is not None and journal.excluded_link != exclude_order_link_id:
            raise AdmissionSnapshotUnavailable("dust_pending_other_buy")
        if account is None or not current.covers(account.revision, exclude_order_link_id):
            raise AdmissionSnapshotUnavailable("account_revision")
        max_age = timedelta(seconds=ACCOUNT_MAX_AGE_SECONDS)
        if not (
            timedelta(0) <= self._utc_now() - account.observed_at <= max_age
            and 0 <= monotonic_ns() - account.observed_ns <= ACCOUNT_MAX_AGE_SECONDS * 1e9
        ):
            raise AdmissionSnapshotUnavailable("account_age")
        symbols = self._required_symbols()

        def filters() -> dict[str, Instrument]:
            found = {}
            for symbol in symbols:
                instrument = self._instruments.current(symbol, max_age=_FILTER_AGE)
                if instrument is None:
                    raise AdmissionSnapshotUnavailable("instrument_age")
                found[symbol] = instrument
            return found

        instruments = filters()
        dust = self._dust.evaluate(journal.evidence, instruments, since=since)

        def dust_is_current() -> bool:
            try:
                latest_filters = filters()
            except AdmissionSnapshotUnavailable:
                return False
            if latest_filters != instruments:
                return False
            latest = self._dust.evaluate(journal.evidence, latest_filters, since=since)
            return {item.cycle_id for item in latest.allowances} == {
                item.cycle_id for item in dust.allowances
            } and latest.realized_pnl == dust.realized_pnl

        return AdmissionSnapshot(
            current.version,
            instruments[self.symbol],
            dust,
            account.balances,
            account.fee,
            account.observed_at,
            account.observed_ns,
            dust_is_current,
        )
