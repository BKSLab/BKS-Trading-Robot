"""Интервалы свечей Bybit -> длительность (T1.5/T1.6).

Единая точка перевода нотации Bybit (1, 5, 60, D, ...) в миллисекунды:
resume backfill'а (T1.5) и восстановление последних свечей market state (T1.6).
"""

from src.exceptions import DomainValidationError

# Интервалы Bybit V5 kline -> длительность в миллисекундах.
INTERVAL_MS: dict[str, int] = {
    "1": 60_000,
    "3": 180_000,
    "5": 300_000,
    "15": 900_000,
    "30": 1_800_000,
    "60": 3_600_000,
    "120": 7_200_000,
    "240": 14_400_000,
    "360": 21_600_000,
    "720": 43_200_000,
    "D": 86_400_000,
    "W": 604_800_000,
    "M": 2_592_000_000,
}


def interval_to_ms(interval: str) -> int:
    """Длительность интервала Bybit в миллисекундах.

    Raises:
        DomainValidationError: интервал не из реестра Bybit.
    """
    try:
        return INTERVAL_MS[interval]
    except KeyError:
        raise DomainValidationError(f"Unknown Bybit kline interval: {interval!r}.") from None
