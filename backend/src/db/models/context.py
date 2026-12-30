"""ORM-модели контура новостей/контекста (T4.1).

Семь таблиц по News-спеке §5/§6: реестр источников, неизменяемый сырой
ingestion, нормализованные события со свидетельствами, метрики, версионированные
снапшоты для LLM/backtest и журнал задач планировщика.

Время — UTC TIMESTAMPTZ; `parser_config`/теги/символы/состав снапшота — JSONB.
Предлагаемые сроки хранения и операционная очистка определяются отдельно;
DDL-миграция 0007 создаёт схему без запуска очистки или сбора источников.
"""

from datetime import datetime
from decimal import Decimal
from typing import Any

import sqlalchemy as sa
from sqlalchemy import BigInteger, DateTime, Identity, Index, Integer, Numeric, String, Text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from src.db.base import Base

_NUMERIC = Numeric(38, 18)

_EMPTY_ARRAY = sa.text("'[]'::jsonb")
_EMPTY_OBJECT = sa.text("'{}'::jsonb")


class ContextSourceRecord(Base):
    """Источник данных контекста: реестр с настройками парсинга и здоровья."""

    __tablename__ = "context_sources"

    __table_args__ = (
        # Имя — естественный ключ реестра и основа идемпотентного seed
        # (News-спека §2: каждый источник подключается записью в БД).
        sa.UniqueConstraint("name", name="uq_context_sources_name"),
    )

    id: Mapped[int] = mapped_column(
        BigInteger,
        Identity(),
        primary_key=True,
        doc="Суррогатный ключ записи.",
        comment="Суррогатный ключ записи.",
    )
    name: Mapped[str] = mapped_column(
        String(200),
        nullable=False,
        doc="Человекочитаемое имя источника; естественный ключ реестра.",
        comment="Имя источника; естественный ключ (uq), основа идемпотентного seed.",
    )
    kind: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        doc="Тип адаптера: rss, json_api, ics или html (News-спека §5).",
        comment="Тип адаптера: rss / json_api / ics / html.",
    )
    url: Mapped[str] = mapped_column(
        String(2048),
        nullable=False,
        doc="URL источника; пользовательские URL проходят SSRF-проверку (T4.2).",
        comment="URL источника; SSRF-проверка — на уровне fetch-фреймворка.",
    )
    enabled: Mapped[bool] = mapped_column(
        sa.Boolean(),
        nullable=False,
        server_default=sa.false(),
        doc="False по умолчанию: включение только после smoke-теста (спека §14).",
        comment="False по умолчанию; включение — только после smoke-теста.",
    )
    priority: Mapped[str] = mapped_column(
        String(8),
        nullable=False,
        server_default="P2",
        doc="Приоритет источника: P0, P1 или P2 (News-спека §2).",
        comment="Приоритет: P0 / P1 / P2 (News-спека §2).",
    )
    language: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        server_default="en",
        doc="Основной язык контента (ISO 639-1).",
        comment="Основной язык контента (ISO 639-1).",
    )
    tags: Mapped[list[str]] = mapped_column(
        JSONB,
        nullable=False,
        server_default=_EMPTY_ARRAY,
        doc="Свободные метки для фильтрации и детекторов.",
        comment="Свободные метки источника (JSONB-массив).",
    )
    symbol_scope: Mapped[list[str]] = mapped_column(
        JSONB,
        nullable=False,
        server_default=_EMPTY_ARRAY,
        doc="Символы, которые этот источник может затрагивать; пусто = рынок в целом.",
        comment="Затрагиваемые символы (JSONB-массив); [] = общерыночный.",
    )
    poll_interval_seconds: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        doc="Базовый интервал опроса; scheduler берёт его из реестра (спека §10).",
        comment="Базовый интервал опроса в секундах (дефолтные интервалы — спека §10).",
    )
    timeout_seconds: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default="30",
        doc="Таймаут одного HTTP-запроса.",
        comment="Таймаут HTTP-запроса в секундах.",
    )
    max_items_per_poll: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default="100",
        doc="Верхняя граница элементов, принимаемых за один проход.",
        comment="Максимум элементов за один poll.",
    )
    parser_config: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        server_default=_EMPTY_OBJECT,
        doc="Конфиг адаптера: только разрешённые поля, без секретов (спека §5).",
        comment="Конфиг парсера (JSONB); секреты запрещены — только credential_ref.",
    )
    credential_ref: Mapped[str | None] = mapped_column(
        String(200),
        nullable=True,
        doc="Ссылка на env-переменную с ключом; сам токен в БД не хранится.",
        comment="Имя env-переменной с ключом; токен в БД не хранится.",
    )
    etag: Mapped[str | None] = mapped_column(
        String(512),
        nullable=True,
        doc="HTTP ETag последнего ответа для If-None-Match (спека §10).",
        comment="HTTP ETag последнего ответа.",
    )
    last_modified: Mapped[str | None] = mapped_column(
        String(512),
        nullable=True,
        doc="HTTP Last-Modified последнего ответа для If-Modified-Since.",
        comment="HTTP Last-Modified последнего ответа.",
    )
    last_checked_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Когда источник последний раз опрашивался (UTC).",
        comment="Время последнего опроса (UTC).",
    )
    last_success_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Когда последний раз получен успешный ответ (UTC).",
        comment="Время последнего успешного fetch (UTC).",
    )
    last_error_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Когда последний раз зафиксирована ошибка (UTC).",
        comment="Время последней ошибки (UTC).",
    )
    last_error: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        doc="Текст последней ошибки; без секретов и полного тела ответа.",
        comment="Текст последней ошибки (без секретов).",
    )
    consecutive_errors: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default="0",
        doc="Счётчик подряд идущих ошибок — вход circuit breaker (T4.2).",
        comment="Счётчик подряд идущих ошибок (circuit breaker).",
    )
    health_status: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        server_default="healthy",
        doc="healthy / degraded / stale / unavailable (News-спека §10).",
        comment="Статус здоровья: healthy / degraded / stale / unavailable.",
    )
    robots_policy_checked_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Когда проверялись robots.txt/условия для HTML-источника (UTC).",
        comment="Время проверки robots.txt/условий (UTC).",
    )
    terms_checked_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Когда проверялись условия использования источника (UTC).",
        comment="Время проверки условий использования (UTC).",
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=sa.func.now(),
        nullable=False,
        doc="Время создания записи (UTC).",
        comment="Время создания записи (UTC).",
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=sa.func.now(),
        onupdate=sa.func.now(),
        nullable=False,
        doc="Время последнего обновления записи (UTC).",
        comment="Время последнего обновления записи (UTC).",
    )

    def __repr__(self) -> str:
        return f"<ContextSourceRecord(name='{self.name}', kind='{self.kind}')>"


class ContextRawItemRecord(Base):
    """Неизменяемый факт получения: сырые элементы источников.

    Дедупликация на уровне источника — `(source_id, external_id)`; полные
    тексты не хранятся (заголовки/выдержки, спека §6); retention — 30 суток.
    """

    __tablename__ = "context_raw_items"

    __table_args__ = (
        sa.UniqueConstraint("source_id", "ingestion_key", name="uq_context_raw_items_ingestion"),
        # Межисточниковая дедупликация по canonical content_hash (T4.5).
        Index("ix_context_raw_items_content_hash", "content_hash"),
    )

    id: Mapped[int] = mapped_column(
        BigInteger,
        Identity(),
        primary_key=True,
        doc="Суррогатный ключ записи.",
        comment="Суррогатный ключ записи.",
    )
    source_id: Mapped[int] = mapped_column(
        BigInteger,
        sa.ForeignKey("context_sources.id", ondelete="CASCADE"),
        nullable=False,
        doc="Источник, из которого получен элемент.",
        comment="Источник элемента (FK, cascade).",
    )
    external_id: Mapped[str | None] = mapped_column(
        String(512),
        nullable=True,
        doc="Идентификатор элемента в терминах источника; часть ключа дедупликации.",
        comment="Внешний идентификатор в терминах источника; NULL не участвует в uq.",
    )
    source_url: Mapped[str] = mapped_column(
        String(2048),
        nullable=False,
        doc="URL элемента как получен (до canonical-нормализации, T4.5).",
        comment="URL элемента как получен.",
    )
    fetched_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Когда платформа получила элемент (UTC).",
        comment="Время получения платформой (UTC).",
    )
    http_status: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        doc="HTTP-статус ответа источника; NULL для локальных/файловых данных.",
        comment="HTTP-статус ответа; NULL, если неприменимо.",
    )
    content_hash: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        doc="SHA-256 нормализованного контента (hex); основа content-дедупликации.",
        comment="SHA-256 контента (hex 64); по колонке — дедупликация.",
    )
    title: Mapped[str | None] = mapped_column(
        String(1024),
        nullable=True,
        doc="Исходный заголовок как получен (без очистки HTML).",
        comment="Исходный заголовок как получен.",
    )
    description: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        doc="Исходная выдержка/описание как получено.",
        comment="Исходная выдержка/описание как получено.",
    )
    diagnostic_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        server_default="new",
        doc="Диагностический статус: new / parsed / failed.",
        comment="Диагностический статус: new / parsed / failed.",
    )
    parser_payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        server_default=_EMPTY_OBJECT,
        doc="Структурированные сырые поля адаптера для воспроизводимого parse; без HTML body.",
        comment="Bounded исходные поля адаптера (JSONB); не нормализованный event.",
    )
    ingestion_key: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        doc="Identity/content key новых immutable observations.",
        comment="Identity/content key; NULL для legacy raw без backfill.",
    )
    normalization_error: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
        doc="Безопасный код ошибки нормализации.",
        comment="Код ошибки нормализации; без содержимого источника.",
    )

    def __repr__(self) -> str:
        return (
            f"<ContextRawItemRecord(source_id={self.source_id}, external_id={self.external_id!r})>"
        )


class ContextEventRecord(Base):
    """Нормализованное событие рыночного контекста (спека §6)."""

    __tablename__ = "context_events"

    __table_args__ = (
        # Окна трендов (1h/6h/24h/72h) и запрет look-ahead (observed_at <= as_of)
        # обслуживаются выборками по observed_at.
        Index("ix_context_events_observed_at", "observed_at"),
    )

    id: Mapped[int] = mapped_column(
        BigInteger,
        Identity(),
        primary_key=True,
        doc="Суррогатный ключ записи.",
        comment="Суррогатный ключ записи.",
    )
    event_type: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        doc="Категория события (спека §3): exchange_operational, security_incident, ...",
        comment="Категория события по спеке §3.",
    )
    title: Mapped[str] = mapped_column(
        String(1024),
        nullable=False,
        doc="Нормализованный заголовок события.",
        comment="Нормализованный заголовок события.",
    )
    summary: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        doc="Краткая нормализованная сводка.",
        comment="Краткая нормализованная сводка.",
    )
    symbols: Mapped[list[str]] = mapped_column(
        JSONB,
        nullable=False,
        server_default=_EMPTY_ARRAY,
        doc="Затронутые символы; пусто = рынок в целом.",
        comment="Затронутые символы (JSONB-массив); [] = общерыночное.",
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Заявленное автором время публикации (UTC).",
        comment="Заявленное автором время публикации (UTC).",
    )
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Когда платформа узнала о событии (UTC); обязательное поле факта.",
        comment="Время, когда платформа узнала о событии (UTC); NOT NULL.",
    )
    event_time: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Когда событие случилось/случится (UTC).",
        comment="Событийное время — когда случилось/случится (UTC).",
    )
    status: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        server_default="rumor",
        doc="rumor / confirmed / corrected / retracted; история коррекций хранится.",
        comment="Статус: rumor / confirmed / corrected / retracted.",
    )
    severity: Mapped[str | None] = mapped_column(
        String(16),
        nullable=True,
        doc="Серьёзность (info / warning / critical); интерпретация — в детекторах.",
        comment="Серьёзность: info / warning / critical.",
    )
    confidence: Mapped[Decimal | None] = mapped_column(
        Numeric(5, 4),
        nullable=True,
        doc="Оценка надёжности факта в [0, 1]; не вероятность роста цены.",
        comment="Надёжность факта в [0, 1]; не ценовой прогноз.",
    )
    source_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default="1",
        doc="Число независимых источников; перепечатки не считаются.",
        comment="Число независимых подтверждающих источников.",
    )
    cluster_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        doc="ID кластера одного сюжета из разных источников (T4.5).",
        comment="Кластер одного сюжета; NULL до кластеризации.",
    )

    def __repr__(self) -> str:
        return f"<ContextEventRecord(type='{self.event_type}', status='{self.status}')>"


class ContextEventEvidenceRecord(Base):
    """Свидетельство события: ссылка на источник, роль и fingerprint (спека §6)."""

    __tablename__ = "context_event_evidence"
    __table_args__ = (sa.UniqueConstraint("raw_item_id", name="uq_context_evidence_raw"),)

    id: Mapped[int] = mapped_column(
        BigInteger,
        Identity(),
        primary_key=True,
        doc="Суррогатный ключ записи.",
        comment="Суррогатный ключ записи.",
    )
    event_id: Mapped[int] = mapped_column(
        BigInteger,
        sa.ForeignKey("context_events.id", ondelete="CASCADE"),
        nullable=False,
        doc="Событие, к которому относится свидетельство.",
        comment="Событие (FK, cascade).",
    )
    source_id: Mapped[int] = mapped_column(
        BigInteger,
        sa.ForeignKey("context_sources.id", ondelete="RESTRICT"),
        nullable=False,
        doc="Источник свидетельства; запрет удаления сохраняет историю.",
        comment="Источник (FK, RESTRICT — история не теряется).",
    )
    url: Mapped[str] = mapped_column(
        String(2048),
        nullable=False,
        doc="URL доказательства (canonical, без трекинга — T4.5).",
        comment="URL доказательства.",
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Дата публикации доказательства (UTC).",
        comment="Дата публикации доказательства (UTC).",
    )
    role: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        server_default="secondary",
        doc="primary / secondary по источниковой иерархии (спека §3).",
        comment="Роль: primary / secondary.",
    )
    excerpt: Mapped[str | None] = mapped_column(
        String(2000),
        nullable=True,
        doc="Короткая выдержка; только при наличии права на хранение текста.",
        comment="Короткая выдержка (ограничена 2000 символов).",
    )
    fingerprint: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        doc="Content fingerprint выдержки (SHA-256 hex).",
        comment="Fingerprint выдержки (SHA-256 hex).",
    )
    raw_item_id: Mapped[int | None] = mapped_column(
        BigInteger,
        sa.ForeignKey("context_raw_items.id", ondelete="RESTRICT"),
        nullable=True,
        doc="Неизменяемое исходное наблюдение.",
        comment="Raw observation; NULL legacy.",
    )
    observed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Когда свидетельство стало известно.",
        comment="Время наблюдения свидетельства; NULL legacy.",
    )

    def __repr__(self) -> str:
        return f"<ContextEventEvidenceRecord(event_id={self.event_id}, role='{self.role}')>"


class ContextMetricSampleRecord(Base):
    """Структурированный числовой показатель рынка (спека §6).

    Примеры: Fear & Greed, капитализация/доминирование BTC. Различаются
    `published_at` (момент официальной публикации значения) и `observed_at`
    (когда платформа его получила) — для бэктестинга важен именно published_at.
    """

    __tablename__ = "context_metric_samples"

    __table_args__ = (
        sa.UniqueConstraint("raw_item_id", "metric_name", name="uq_context_metric_raw_name"),
        Index(
            "ix_context_metric_samples_metric_observed",
            "metric_name",
            "observed_at",
        ),
    )

    id: Mapped[int] = mapped_column(
        BigInteger,
        Identity(),
        primary_key=True,
        doc="Суррогатный ключ записи.",
        comment="Суррогатный ключ записи.",
    )
    metric_name: Mapped[str] = mapped_column(
        String(128),
        nullable=False,
        doc="Имя показателя, напр. fear_greed_index, btc_dominance.",
        comment="Имя показателя.",
    )
    value: Mapped[Decimal] = mapped_column(
        _NUMERIC,
        nullable=False,
        doc="Значение показателя.",
        comment="Значение показателя.",
    )
    unit: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        doc="Единица измерения (percent, index, usd, ...).",
        comment="Единица измерения.",
    )
    period: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        doc="Период наблюдения, напр. day; NULL для моментальных значений.",
        comment="Период наблюдения.",
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Момент официальной публикации значения (UTC); важен для backtest.",
        comment="Официальная публикация значения (UTC).",
    )
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Когда платформа получила значение (UTC).",
        comment="Время получения платформой (UTC).",
    )
    source_id: Mapped[int | None] = mapped_column(
        BigInteger,
        sa.ForeignKey("context_sources.id", ondelete="SET NULL"),
        nullable=True,
        doc="Источник значения; NULL — вычисленная платформой агрегатная метрика.",
        comment="Источник (FK); NULL = платформенная агрегатная метрика.",
    )
    version: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        server_default="1",
        doc="Версия формата/метода расчёта показателя.",
        comment="Версия формата/метода расчёта.",
    )
    raw_item_id: Mapped[int | None] = mapped_column(
        BigInteger,
        sa.ForeignKey("context_raw_items.id", ondelete="RESTRICT"),
        nullable=True,
        doc="Происхождение metric/revision для воспроизводимости.",
        comment="Raw metric observation; NULL legacy.",
    )

    def __repr__(self) -> str:
        return f"<ContextMetricSampleRecord(metric='{self.metric_name}', value={self.value})>"


class ContextSnapshotRecord(Base):
    """Версионированный контекст для LLM и UI (спека §6, формат §8).

    Снапшоты не удаляются (retention-политика из OPEN_QUESTIONS п.4): они —
    основа воспроизводимого бэктестинга, поэтому cleanup на эту таблицу
    не распространяется.
    """

    __tablename__ = "context_snapshots"
    __table_args__ = (sa.UniqueConstraint("input_hash", name="uq_context_snapshot_input"),)

    id: Mapped[int] = mapped_column(
        BigInteger,
        Identity(),
        primary_key=True,
        doc="Суррогатный ключ записи.",
        comment="Суррогатный ключ записи.",
    )
    as_of: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Граница look-ahead: только элементы с observed_at <= as_of (UTC).",
        comment="Верхняя граница входных данных (UTC); запрет look-ahead.",
    )
    valid_until: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Время устаревания снапшота (UTC); клиенты обязаны перезапросить.",
        comment="Время устаревания снапшота (UTC).",
    )
    symbols: Mapped[list[str]] = mapped_column(
        JSONB,
        nullable=False,
        server_default=_EMPTY_ARRAY,
        doc="Символы, покрытые снапшотом.",
        comment="Покрытые символы (JSONB-массив).",
    )
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        server_default=_EMPTY_OBJECT,
        doc="Итоговый JSON по схеме спеки §8 (health, events, metrics, evidence).",
        comment="Итоговый JSON снапшота по схеме спеки §8.",
    )
    schema_version: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        server_default="1",
        doc="Версия схемы снапшота (мажор правил версионирования WS-событий).",
        comment="Версия схемы снапшота.",
    )
    model_id: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
        doc="Модель LLM, если снапшот обогащён анализом; NULL — детерминированный.",
        comment="Модель анализа; NULL — без LLM.",
    )
    prompt_version: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        doc="Версия промпта анализа.",
        comment="Версия промпта анализа.",
    )
    input_item_ids: Mapped[list[int]] = mapped_column(
        JSONB,
        nullable=False,
        server_default=_EMPTY_ARRAY,
        doc="ID raw-элементов/событий/метрик, из которых собран снапшот.",
        comment="ID входных элементов снапшота (JSONB-массив).",
    )
    generated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=sa.func.now(),
        nullable=False,
        doc="Время генерации снапшота (UTC).",
        comment="Время генерации снапшота (UTC).",
    )
    input_hash: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        doc="Hash входов, policy и as_of для идемпотентности.",
        comment="Hash детерминированных входов; NULL legacy.",
    )

    def __repr__(self) -> str:
        return (
            f"<ContextSnapshotRecord(as_of={self.as_of}, schema_version='{self.schema_version}')>"
        )


class ContextEventRevisionRecord(Base):
    """Append-only event projection after each distinct raw observation."""

    __tablename__ = "context_event_revisions"
    __table_args__ = (
        sa.UniqueConstraint("raw_item_id", name="uq_context_revision_raw"),
        Index("ix_context_revision_event_observed", "event_id", "observed_at"),
        Index("ix_context_revision_identity", "identity_key"),
        Index("ix_context_revision_cluster_observed", "cluster_key", "observed_at"),
        Index("ix_context_revision_canonical", "canonical_url"),
    )
    id: Mapped[int] = mapped_column(
        BigInteger,
        Identity(),
        primary_key=True,
        doc="Revision key.",
        comment="Append-only revision key.",
    )
    event_id: Mapped[int] = mapped_column(
        BigInteger,
        sa.ForeignKey("context_events.id", ondelete="CASCADE"),
        nullable=False,
        doc="Stable story identity.",
        comment="Stable story identity.",
    )
    raw_item_id: Mapped[int] = mapped_column(
        BigInteger,
        sa.ForeignKey("context_raw_items.id", ondelete="RESTRICT"),
        nullable=False,
        doc="Raw provenance.",
        comment="Immutable raw provenance.",
    )
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Knowledge boundary.",
        comment="UTC knowledge boundary.",
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Declared publication time.",
        comment="Declared publication time.",
    )
    identity_key: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        doc="Source + source item identity.",
        comment="Source item identity hash.",
    )
    canonical_url: Mapped[str] = mapped_column(
        String(2048),
        nullable=False,
        doc="Canonical evidence URL.",
        comment="Canonical evidence URL.",
    )
    fingerprint: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        doc="Normalized content hash.",
        comment="Normalized content hash.",
    )
    cluster_key: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        doc="Conservative exact story cluster.",
        comment="Exact normalized story cluster key.",
    )
    language: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        doc="Declared/recognized language.",
        comment="Language, und when unknown.",
    )
    primary: Mapped[bool] = mapped_column(
        sa.Boolean(),
        nullable=False,
        doc="Verified official provenance.",
        comment="Official primary provenance.",
    )
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        doc="Versioned event projection.",
        comment="Immutable ContextEvent JSON.",
    )


class ContextUpdateRecord(Base):
    """Durable private-context stream cursor; REST remains the source of truth."""

    __tablename__ = "context_updates"
    __table_args__ = (sa.UniqueConstraint("idempotency_key", name="uq_context_update_key"),)
    id: Mapped[int] = mapped_column(
        BigInteger,
        Identity(),
        primary_key=True,
        doc="Stream cursor.",
        comment="Monotonic durable stream cursor.",
    )
    kind: Mapped[str] = mapped_column(
        String(40),
        nullable=False,
        doc="Private context event kind.",
        comment="Private context event kind.",
    )
    entity_id: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        doc="Referenced source/event/snapshot.",
        comment="Referenced entity key.",
    )
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        doc="Bounded public context payload.",
        comment="No credentials/HTML bodies.",
    )
    idempotency_key: Mapped[str] = mapped_column(
        String(128),
        nullable=False,
        doc="Projection idempotency key.",
        comment="Unique projection idempotency key.",
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Recorded UTC time.",
        comment="Recorded UTC time.",
    )


class ContextJobRecord(Base):
    """Журнал задач планировщика сбора: попытки, latency, ошибки (спека §6).

    Retention-политика (OPEN_QUESTIONS п.4): 7 суток; очистка — операционной
    командой по started_at (индекс обслуживает cleanup-DELETE).
    """

    __tablename__ = "context_jobs"

    __table_args__ = (Index("ix_context_jobs_source_started", "source_id", "started_at"),)

    id: Mapped[int] = mapped_column(
        BigInteger,
        Identity(),
        primary_key=True,
        doc="Суррогатный ключ записи.",
        comment="Суррогатный ключ записи.",
    )
    source_id: Mapped[int] = mapped_column(
        BigInteger,
        sa.ForeignKey("context_sources.id", ondelete="CASCADE"),
        nullable=False,
        doc="Источник, для которого выполнялась задача.",
        comment="Источник задачи (FK, cascade).",
    )
    status: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        server_default="running",
        doc="running / success / failed / partial.",
        comment="Результат: running / success / failed / partial.",
    )
    attempts: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default="1",
        doc="Номер попытки (1 = первая).",
        comment="Номер попытки.",
    )
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Время старта задачи (UTC); по started_at работает retention.",
        comment="Время старта (UTC); колонка retention-очистки.",
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Время завершения задачи (UTC).",
        comment="Время завершения (UTC).",
    )
    latency_ms: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        doc="Фактическая latency fetch в миллисекундах (метрика source_fetch_latency).",
        comment="Fetch latency, мс.",
    )
    error: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        doc="Текст ошибки; без секретов и полного тела ответа.",
        comment="Текст ошибки (без секретов).",
    )
    next_retry_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Запланированное время следующей попытки (UTC).",
        comment="Время следующей попытки (UTC).",
    )

    def __repr__(self) -> str:
        return f"<ContextJobRecord(source_id={self.source_id}, status='{self.status}')>"
