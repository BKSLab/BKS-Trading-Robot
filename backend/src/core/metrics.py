"""Лёгкий in-memory реестр метрик (T1.9, spec §10): gauges и counters.

Минимальный механизм для M1 — без Prometheus-зависимостей (полноценный
экспорт метрик и дашборды — T7.2). Компоненты процесса публикуют значения
через `set_gauge`/`inc_counter`; read-only эндпоинт отдаёт снапшот реестра.

Реестр процесс-local: stream worker публикует рыночные события через
bridge (ADR-0003), backend-процесс наблюдает ретрансляцию и ведёт свою
копию метрик (см. `src/services/stream_metrics.py`). Ключи снапшота
форматируются в стиле Prometheus (`name{label=value}`), чтобы переход
на T7.2 не менял имена.
"""

from collections.abc import Mapping

# Ключ реестра: имя метрики + упорядоченный набор лейблов.
MetricKey = tuple[str, tuple[tuple[str, str], ...]]


def _key(name: str, labels: Mapping[str, str] | None) -> MetricKey:
    return name, tuple(sorted((labels or {}).items()))


def _format(key: MetricKey) -> str:
    name, labels = key
    if not labels:
        return name
    rendered = ",".join(f"{label}={value}" for label, value in labels)
    return f"{name}{{{rendered}}}"


class MetricsRegistry:
    """Gauge/counter хранилище с плоским снапшотом для HTTP-экспорта."""

    def __init__(self) -> None:
        self._gauges: dict[MetricKey, float] = {}
        self._counters: dict[MetricKey, float] = {}

    def set_gauge(
        self, name: str, value: float, labels: Mapping[str, str] | None = None
    ) -> None:
        """Установить gauge; повторная установка перезаписывает значение."""
        self._gauges[_key(name, labels)] = float(value)

    def gauge(self, name: str, labels: Mapping[str, str] | None = None) -> float | None:
        """Текущее значение gauge; None, пока метрика не публиковалась."""
        return self._gauges.get(_key(name, labels))

    def inc_counter(
        self, name: str, value: float = 1.0, labels: Mapping[str, str] | None = None
    ) -> None:
        """Увеличить counter на `value` (по умолчанию на 1)."""
        key = _key(name, labels)
        self._counters[key] = self._counters.get(key, 0.0) + float(value)

    def collect(self) -> dict[str, float]:
        """Плоский снапшот: `name{label=value}` -> value, gauges + counters."""
        snapshot = {_format(key): value for key, value in self._gauges.items()}
        snapshot.update({_format(key): value for key, value in self._counters.items()})
        return snapshot
