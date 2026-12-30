"""Seven context persistence tables (T4.1); DDL only, sources seeded separately."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0007_context"
down_revision: str | None = "0006_protection_status"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Создать реестр и журнал контекста без включения источников."""
    op.create_table(
        "context_events",
        sa.Column(
            "id",
            sa.BigInteger(),
            sa.Identity(always=False),
            nullable=False,
            comment="Суррогатный ключ записи.",
        ),
        sa.Column(
            "event_type",
            sa.String(length=32),
            nullable=False,
            comment="Категория события по спеке §3.",
        ),
        sa.Column(
            "title",
            sa.String(length=1024),
            nullable=False,
            comment="Нормализованный заголовок события.",
        ),
        sa.Column("summary", sa.Text(), nullable=True, comment="Краткая нормализованная сводка."),
        sa.Column(
            "symbols",
            postgresql.JSONB(),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="Затронутые символы (JSONB-массив); [] = общерыночное.",
        ),
        sa.Column(
            "published_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="Заявленное автором время публикации (UTC).",
        ),
        sa.Column(
            "observed_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Время, когда платформа узнала о событии (UTC); NOT NULL.",
        ),
        sa.Column(
            "event_time",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="Событийное время — когда случилось/случится (UTC).",
        ),
        sa.Column(
            "status",
            sa.String(length=16),
            server_default="rumor",
            nullable=False,
            comment="Статус: rumor / confirmed / corrected / retracted.",
        ),
        sa.Column(
            "severity",
            sa.String(length=16),
            nullable=True,
            comment="Серьёзность: info / warning / critical.",
        ),
        sa.Column(
            "confidence",
            sa.Numeric(precision=5, scale=4),
            nullable=True,
            comment="Надёжность факта в [0, 1]; не ценовой прогноз.",
        ),
        sa.Column(
            "source_count",
            sa.Integer(),
            server_default="1",
            nullable=False,
            comment="Число независимых подтверждающих источников.",
        ),
        sa.Column(
            "cluster_id",
            sa.String(length=64),
            nullable=True,
            comment="Кластер одного сюжета; NULL до кластеризации.",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_context_events_observed_at", "context_events", ["observed_at"], unique=False
    )
    op.create_table(
        "context_snapshots",
        sa.Column(
            "id",
            sa.BigInteger(),
            sa.Identity(always=False),
            nullable=False,
            comment="Суррогатный ключ записи.",
        ),
        sa.Column(
            "as_of",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Верхняя граница входных данных (UTC); запрет look-ahead.",
        ),
        sa.Column(
            "valid_until",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Время устаревания снапшота (UTC).",
        ),
        sa.Column(
            "symbols",
            postgresql.JSONB(),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="Покрытые символы (JSONB-массив).",
        ),
        sa.Column(
            "payload",
            postgresql.JSONB(),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="Итоговый JSON снапшота по схеме спеки §8.",
        ),
        sa.Column(
            "schema_version",
            sa.String(length=16),
            server_default="1",
            nullable=False,
            comment="Версия схемы снапшота.",
        ),
        sa.Column(
            "model_id",
            sa.String(length=128),
            nullable=True,
            comment="Модель анализа; NULL — без LLM.",
        ),
        sa.Column(
            "prompt_version", sa.String(length=64), nullable=True, comment="Версия промпта анализа."
        ),
        sa.Column(
            "input_item_ids",
            postgresql.JSONB(),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="ID входных элементов снапшота (JSONB-массив).",
        ),
        sa.Column(
            "generated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="Время генерации снапшота (UTC).",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_table(
        "context_sources",
        sa.Column(
            "id",
            sa.BigInteger(),
            sa.Identity(always=False),
            nullable=False,
            comment="Суррогатный ключ записи.",
        ),
        sa.Column(
            "name",
            sa.String(length=200),
            nullable=False,
            comment="Имя источника; естественный ключ (uq), основа идемпотентного seed.",
        ),
        sa.Column(
            "kind",
            sa.String(length=16),
            nullable=False,
            comment="Тип адаптера: rss / json_api / ics / html.",
        ),
        sa.Column(
            "url",
            sa.String(length=2048),
            nullable=False,
            comment="URL источника; SSRF-проверка — на уровне fetch-фреймворка.",
        ),
        sa.Column(
            "enabled",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
            comment="False по умолчанию; включение — только после smoke-теста.",
        ),
        sa.Column(
            "priority",
            sa.String(length=8),
            server_default="P2",
            nullable=False,
            comment="Приоритет: P0 / P1 / P2 (News-спека §2).",
        ),
        sa.Column(
            "language",
            sa.String(length=16),
            server_default="en",
            nullable=False,
            comment="Основной язык контента (ISO 639-1).",
        ),
        sa.Column(
            "tags",
            postgresql.JSONB(),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="Свободные метки источника (JSONB-массив).",
        ),
        sa.Column(
            "symbol_scope",
            postgresql.JSONB(),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="Затрагиваемые символы (JSONB-массив); [] = общерыночный.",
        ),
        sa.Column(
            "poll_interval_seconds",
            sa.Integer(),
            nullable=False,
            comment="Базовый интервал опроса в секундах (дефолтные интервалы — спека §10).",
        ),
        sa.Column(
            "timeout_seconds",
            sa.Integer(),
            server_default="30",
            nullable=False,
            comment="Таймаут HTTP-запроса в секундах.",
        ),
        sa.Column(
            "max_items_per_poll",
            sa.Integer(),
            server_default="100",
            nullable=False,
            comment="Максимум элементов за один poll.",
        ),
        sa.Column(
            "parser_config",
            postgresql.JSONB(),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="Конфиг парсера (JSONB); секреты запрещены — только credential_ref.",
        ),
        sa.Column(
            "credential_ref",
            sa.String(length=200),
            nullable=True,
            comment="Имя env-переменной с ключом; токен в БД не хранится.",
        ),
        sa.Column(
            "etag", sa.String(length=512), nullable=True, comment="HTTP ETag последнего ответа."
        ),
        sa.Column(
            "last_modified",
            sa.String(length=512),
            nullable=True,
            comment="HTTP Last-Modified последнего ответа.",
        ),
        sa.Column(
            "last_checked_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="Время последнего опроса (UTC).",
        ),
        sa.Column(
            "last_success_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="Время последнего успешного fetch (UTC).",
        ),
        sa.Column(
            "last_error_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="Время последней ошибки (UTC).",
        ),
        sa.Column(
            "last_error", sa.Text(), nullable=True, comment="Текст последней ошибки (без секретов)."
        ),
        sa.Column(
            "consecutive_errors",
            sa.Integer(),
            server_default="0",
            nullable=False,
            comment="Счётчик подряд идущих ошибок (circuit breaker).",
        ),
        sa.Column(
            "health_status",
            sa.String(length=16),
            server_default="healthy",
            nullable=False,
            comment="Статус здоровья: healthy / degraded / stale / unavailable.",
        ),
        sa.Column(
            "robots_policy_checked_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="Время проверки robots.txt/условий (UTC).",
        ),
        sa.Column(
            "terms_checked_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="Время проверки условий использования (UTC).",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="Время создания записи (UTC).",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="Время последнего обновления записи (UTC).",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("name", name="uq_context_sources_name"),
    )
    op.create_table(
        "context_event_evidence",
        sa.Column(
            "id",
            sa.BigInteger(),
            sa.Identity(always=False),
            nullable=False,
            comment="Суррогатный ключ записи.",
        ),
        sa.Column("event_id", sa.BigInteger(), nullable=False, comment="Событие (FK, cascade)."),
        sa.Column(
            "source_id",
            sa.BigInteger(),
            nullable=False,
            comment="Источник (FK, RESTRICT — история не теряется).",
        ),
        sa.Column("url", sa.String(length=2048), nullable=False, comment="URL доказательства."),
        sa.Column(
            "published_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="Дата публикации доказательства (UTC).",
        ),
        sa.Column(
            "role",
            sa.String(length=16),
            server_default="secondary",
            nullable=False,
            comment="Роль: primary / secondary.",
        ),
        sa.Column(
            "excerpt",
            sa.String(length=2000),
            nullable=True,
            comment="Короткая выдержка (ограничена 2000 символов).",
        ),
        sa.Column(
            "fingerprint",
            sa.String(length=64),
            nullable=True,
            comment="Fingerprint выдержки (SHA-256 hex).",
        ),
        sa.ForeignKeyConstraint(["event_id"], ["context_events.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["source_id"], ["context_sources.id"], ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_table(
        "context_jobs",
        sa.Column(
            "id",
            sa.BigInteger(),
            sa.Identity(always=False),
            nullable=False,
            comment="Суррогатный ключ записи.",
        ),
        sa.Column(
            "source_id", sa.BigInteger(), nullable=False, comment="Источник задачи (FK, cascade)."
        ),
        sa.Column(
            "status",
            sa.String(length=16),
            server_default="running",
            nullable=False,
            comment="Результат: running / success / failed / partial.",
        ),
        sa.Column(
            "attempts", sa.Integer(), server_default="1", nullable=False, comment="Номер попытки."
        ),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Время старта (UTC); колонка retention-очистки.",
        ),
        sa.Column(
            "finished_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="Время завершения (UTC).",
        ),
        sa.Column("latency_ms", sa.Integer(), nullable=True, comment="Fetch latency, мс."),
        sa.Column("error", sa.Text(), nullable=True, comment="Текст ошибки (без секретов)."),
        sa.Column(
            "next_retry_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="Время следующей попытки (UTC).",
        ),
        sa.ForeignKeyConstraint(["source_id"], ["context_sources.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_context_jobs_source_started", "context_jobs", ["source_id", "started_at"], unique=False
    )
    op.create_table(
        "context_metric_samples",
        sa.Column(
            "id",
            sa.BigInteger(),
            sa.Identity(always=False),
            nullable=False,
            comment="Суррогатный ключ записи.",
        ),
        sa.Column("metric_name", sa.String(length=128), nullable=False, comment="Имя показателя."),
        sa.Column(
            "value",
            sa.Numeric(precision=38, scale=18),
            nullable=False,
            comment="Значение показателя.",
        ),
        sa.Column("unit", sa.String(length=32), nullable=True, comment="Единица измерения."),
        sa.Column("period", sa.String(length=32), nullable=True, comment="Период наблюдения."),
        sa.Column(
            "published_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="Официальная публикация значения (UTC).",
        ),
        sa.Column(
            "observed_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Время получения платформой (UTC).",
        ),
        sa.Column(
            "source_id",
            sa.BigInteger(),
            nullable=True,
            comment="Источник (FK); NULL = платформенная агрегатная метрика.",
        ),
        sa.Column(
            "version",
            sa.String(length=32),
            server_default="1",
            nullable=False,
            comment="Версия формата/метода расчёта.",
        ),
        sa.ForeignKeyConstraint(["source_id"], ["context_sources.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_context_metric_samples_metric_observed",
        "context_metric_samples",
        ["metric_name", "observed_at"],
        unique=False,
    )
    op.create_table(
        "context_raw_items",
        sa.Column(
            "id",
            sa.BigInteger(),
            sa.Identity(always=False),
            nullable=False,
            comment="Суррогатный ключ записи.",
        ),
        sa.Column(
            "source_id", sa.BigInteger(), nullable=False, comment="Источник элемента (FK, cascade)."
        ),
        sa.Column(
            "external_id",
            sa.String(length=512),
            nullable=True,
            comment="Внешний идентификатор в терминах источника; NULL не участвует в uq.",
        ),
        sa.Column(
            "source_url",
            sa.String(length=2048),
            nullable=False,
            comment="URL элемента как получен.",
        ),
        sa.Column(
            "fetched_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Время получения платформой (UTC).",
        ),
        sa.Column(
            "http_status",
            sa.Integer(),
            nullable=True,
            comment="HTTP-статус ответа; NULL, если неприменимо.",
        ),
        sa.Column(
            "content_hash",
            sa.String(length=64),
            nullable=True,
            comment="SHA-256 контента (hex 64); по колонке — дедупликация.",
        ),
        sa.Column(
            "title",
            sa.String(length=1024),
            nullable=True,
            comment="Исходный заголовок как получен.",
        ),
        sa.Column(
            "description",
            sa.Text(),
            nullable=True,
            comment="Исходная выдержка/описание как получено.",
        ),
        sa.Column(
            "diagnostic_status",
            sa.String(length=32),
            server_default="new",
            nullable=False,
            comment="Диагностический статус: new / parsed / failed.",
        ),
        sa.ForeignKeyConstraint(["source_id"], ["context_sources.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "source_id", "external_id", name="uq_context_raw_items_source_external"
        ),
    )
    op.create_index(
        "ix_context_raw_items_content_hash", "context_raw_items", ["content_hash"], unique=False
    )


def downgrade() -> None:
    """Удалить контур контекста в обратном порядке зависимостей."""
    op.drop_table("context_raw_items")
    op.drop_table("context_metric_samples")
    op.drop_table("context_jobs")
    op.drop_table("context_event_evidence")
    op.drop_table("context_sources")
    op.drop_table("context_snapshots")
    op.drop_table("context_events")
