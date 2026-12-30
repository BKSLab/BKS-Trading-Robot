"""Lease единственного trading runtime, включая один виртуальный paper-счёт."""

import asyncio

from sqlalchemy import BigInteger, cast, func, select
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine


class RuntimeLease:
    LOCK_ID = 0x424B535254554E31

    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine
        self._connection: AsyncConnection | None = None
        self._lock = asyncio.Lock()

    async def acquire(self) -> bool:
        """Удерживать отдельное соединение, но не долгую транзакцию."""
        async with self._lock:
            if self._connection is not None:
                return not self._connection.closed and not self._connection.invalidated
            return await self._acquire()

    async def _acquire(self) -> bool:
        connection = await self._engine.connect()
        try:
            acquired = await connection.scalar(
                select(func.pg_try_advisory_lock(cast(self.LOCK_ID, BigInteger)))
            )
            await connection.commit()
        except BaseException:
            # После потери ответа неизвестно, успел ли PostgreSQL взять lock.
            await connection.invalidate()
            await connection.close()
            raise
        if not acquired:
            await connection.close()
            return False
        self._connection = connection
        return True

    async def verify(self) -> bool:
        """Потерянное соединение не даёт продолжить торговлю без lease."""
        async with self._lock:
            return await self._verify()

    async def _verify(self) -> bool:
        connection = self._connection
        if connection is None or connection.closed or connection.invalidated:
            return False
        await connection.execute(select(1))
        await connection.commit()
        return True

    async def close(self) -> None:
        """Явно освободить session-level lock до возврата соединения в пул."""
        async with self._lock:
            await self._close()

    async def _close(self) -> None:
        connection, self._connection = self._connection, None
        if connection is not None:
            try:
                if not connection.invalidated:
                    await connection.execute(
                        select(func.pg_advisory_unlock(cast(self.LOCK_ID, BigInteger)))
                    )
                    await connection.commit()
            except BaseException:
                # Возврат в pool с session-level lock заблокировал бы новый runtime.
                await connection.invalidate()
                raise
            finally:
                await connection.close()
