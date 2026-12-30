"""Portfolio valuation and reproducible journal performance, without exchange I/O."""

import asyncio
import logging
from datetime import datetime, timedelta
from decimal import Decimal

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.domain.common import TradingEnvironment
from src.domain.portfolio import EquityPoint, PortfolioSummary, ValuedBalance
from src.domain.trade_details import AssetFee, TradeDetail
from src.domain.trading.enums import OrderSide, TradeCycleStatus
from src.exceptions import AppError, DomainValidationError, NotFoundError
from src.services.market_state import MarketStateCache
from src.services.ports.operations import OperationsRepositoryFactory
from src.services.runtime import RuntimeUnavailableError, TradingRuntime, confirmed_order_status

logger = logging.getLogger(__name__)


class PortfolioService:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        factory: OperationsRepositoryFactory,
        runtime: TradingRuntime,
        market: MarketStateCache,
        *,
        environment: TradingEnvironment,
        max_age: timedelta,
        sample_seconds: int,
        max_points: int,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._sessions, self._factory, self._runtime, self._market = (
            sessions,
            factory,
            runtime,
            market,
        )
        self._environment, self._max_age = environment, max_age
        self._sample_seconds, self._max_points, self._now = sample_seconds, max_points, utc_now

    async def trade_detail(self, identifier: str) -> TradeDetail:
        """Compute weighted prices only from a complete set of referenced fills."""
        async with self._sessions() as session:
            facts = await self._factory(session, self._environment).trade_facts(identifier)
        if facts is None:
            raise NotFoundError("Trade cycle not found in this environment.")
        entry_ids, exit_ids = set(facts.cycle.entry_fill_ids), set(facts.cycle.exit_fill_ids)
        opposite = OrderSide.SELL if facts.cycle.side == OrderSide.BUY else OrderSide.BUY
        complete = bool(entry_ids) and (
            {fill.exec_id for fill in facts.entry_fills} == entry_ids
            and {fill.exec_id for fill in facts.exit_fills} == exit_ids
            and not entry_ids & exit_ids
            and all(fill.side == facts.cycle.side for fill in facts.entry_fills)
            and all(fill.side == opposite for fill in facts.exit_fills)
            and (facts.cycle.status != TradeCycleStatus.CLOSED or bool(exit_ids))
        )
        linked = {order.order_link_id for order in facts.orders} & {
            order.order_link_id for order in facts.exchange_orders
        }
        complete = complete and all(
            fill.order_link_id is not None and fill.order_link_id in linked
            for fill in [*facts.entry_fills, *facts.exit_fills]
        )
        for observed in facts.exchange_orders:
            intent = next(
                (order for order in facts.orders if order.order_link_id == observed.order_link_id),
                None,
            )
            confirmed_qty = sum(
                (
                    fill.qty
                    for fill in [*facts.entry_fills, *facts.exit_fills]
                    if fill.order_link_id == observed.order_link_id
                ),
                Decimal(0),
            )
            if intent is None or not confirmed_order_status(intent, observed, confirmed_qty)[1]:
                complete = False
        facts.fills_complete = complete
        fees: dict[str, Decimal] = {}
        for fill in [*facts.entry_fills, *facts.exit_fills]:
            fees[fill.fee_asset] = fees.get(fill.fee_asset, Decimal(0)) + fill.fee
        facts.fees = [AssetFee(asset=asset, total=fees[asset]) for asset in sorted(fees)]
        if complete:
            facts.entry_qty = sum((fill.qty for fill in facts.entry_fills), Decimal(0))
            facts.exit_qty = sum((fill.qty for fill in facts.exit_fills), Decimal(0))
            facts.entry_avg_price = (
                sum((fill.price * fill.qty for fill in facts.entry_fills), Decimal(0))
                / facts.entry_qty
                if facts.entry_qty
                else None
            )
            facts.exit_avg_price = (
                sum((fill.price * fill.qty for fill in facts.exit_fills), Decimal(0))
                / facts.exit_qty
                if facts.exit_qty
                else None
            )
        return facts

    def valuation(self) -> tuple[list[ValuedBalance], Decimal | None, datetime | None]:
        """Value verified balances at fresh prices; unknown assets invalidate total equity."""
        try:
            balances, synced, stale_balances = self._runtime.balances()
        except RuntimeUnavailableError:
            return [], None, None
        now = self._now()
        results = []
        total = Decimal(0)
        complete = not stale_balances
        for balance in balances:
            price = Decimal(1) if balance.asset == "USDT" else None
            at = synced if price is not None else None
            if price is None:
                ticker = self._market.ticker(f"{balance.asset}USDT")
                if ticker and timedelta(0) <= now - ticker.observed_at <= self._max_age:
                    price, at = ticker.last_price, ticker.observed_at
            value = balance.total * price if price is not None and price > 0 else None
            if balance.total == 0:
                value = Decimal(0)
            stale = stale_balances or value is None
            complete = complete and not stale
            total += value if value is not None else Decimal(0)
            results.append(
                ValuedBalance(
                    asset=balance.asset,
                    free=balance.free,
                    locked=balance.locked,
                    value_usdt=value,
                    price_time=at,
                    is_stale=stale,
                )
            )
        return results, total if complete and balances else None, synced

    async def summary(self, start: datetime, end: datetime) -> PortfolioSummary:
        """Aggregate the full requested interval, with bounded observed equity history."""
        if (
            start.tzinfo is None
            or end.tzinfo is None
            or not timedelta(0) < end - start <= timedelta(days=90)
        ):
            raise DomainValidationError("Expected aware UTC interval of at most 90 days.")
        async with self._sessions() as session:
            repository = self._factory(session, self._environment)
            stats = await repository.statistics(start, end)
            points = await repository.equity_points(start, end, self._max_points + 1)
        history_complete = len(points) <= self._max_points
        points = points[: self._max_points]
        peak = Decimal(0)
        max_drawdown = Decimal(0)
        for point in points:
            peak = max(peak, point.equity_usdt)
            point.drawdown_pct = ((peak - point.equity_usdt) / peak * 100) if peak else Decimal(0)
            max_drawdown = max(max_drawdown, point.drawdown_pct)
        # Preserve first/last and trough of each bucket in the displayed curve.
        if len(points) > 1500:
            stride = (len(points) + 499) // 500
            selected: dict[datetime, EquityPoint] = {}
            for offset in range(0, len(points), stride):
                chunk = points[offset : offset + stride]
                for point in (chunk[0], max(chunk, key=lambda item: item.drawdown_pct), chunk[-1]):
                    selected[point.time] = point
            points = [selected[key] for key in sorted(selected)]
        balances, equity, _ = self.valuation()
        return PortfolioSummary(
            start=start,
            end=end,
            balances=balances,
            equity_usdt=equity,
            realized_pnl=stats.realized_pnl,
            fees_paid_usdt=stats.fees_usdt,
            fees_complete=stats.fees_complete,
            closed_trades=stats.closed_trades,
            win_rate=Decimal(stats.wins) / stats.closed_trades if stats.closed_trades else None,
            average_win=stats.win_total / stats.wins if stats.wins else None,
            average_loss=stats.loss_total / stats.losses if stats.losses else None,
            profit_factor=stats.win_total / abs(stats.loss_total) if stats.loss_total else None,
            equity_curve=points,
            max_drawdown_pct=max_drawdown if points and history_complete else None,
            history_complete=history_complete,
        )

    async def sample_once(self) -> bool:
        """Persist actual valuation only; never invent pre-observation history."""
        _, value, _ = self.valuation()
        if value is None:
            return False
        now = self._now()
        bucket = datetime.fromtimestamp(
            int(now.timestamp()) // self._sample_seconds * self._sample_seconds,
            tz=now.tzinfo,
        )
        async with self._sessions() as session:
            await self._factory(session, self._environment).save_equity(
                EquityPoint(time=now, equity_usdt=value),
                bucket,
            )
        return True

    async def run_sampler(self) -> None:
        """Read-only balance observer; retries do not affect the trading loop."""
        while True:
            try:
                await self.sample_once()
            except AppError as error:
                logger.warning("⚠️ equity sample unavailable (error_type=%s)", type(error).__name__)
            await asyncio.sleep(self._sample_seconds)
