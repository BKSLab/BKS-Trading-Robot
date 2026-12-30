"""Application configuration via pydantic-settings.

Reads `backend/.env` (working directory of the backend process).
`SecretStr` is used only for real secrets (API keys, passwords).
"""

from decimal import Decimal
from enum import StrEnum
from functools import lru_cache
from urllib.parse import urlsplit

from pydantic import BaseModel, Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL

from src.core.autopilot_settings import AutopilotSettings
from src.core.llm_settings import LlmSettings
from src.core.observation_settings import AccountObservationSettings
from src.core.strategy_settings import StrategyResearchSettings, strategy_configuration_hash
from src.domain.context.pipeline import ContextPolicy
from src.domain.strategies.contracts import STRATEGY_IDS


class TradingMode(StrEnum):
    """Trading environments; live is blocked without an explicit acknowledgement."""

    PAPER = "paper"
    DEMO = "demo"
    TESTNET = "testnet"
    LIVE = "live"


class EnvironmentConfig(BaseModel):
    """Network endpoints of one Bybit environment.

    Demo endpoints are verified against the official docs (ADR-0002, T0.6):
    private demo has its own host, public streams reuse mainnet addresses.
    """

    rest_base_url: str
    ws_public_url: str
    ws_private_url: str

    @property
    def rest_host(self) -> str:
        """Host part of the REST base URL (used for overlap validation)."""
        return urlsplit(self.rest_base_url).hostname or self.rest_base_url


MAINNET_ENVIRONMENT = EnvironmentConfig(
    rest_base_url="https://api.bybit.com",
    ws_public_url="wss://stream.bybit.com/v5/public/spot",
    ws_private_url="wss://stream.bybit.com/v5/private",
)

TESTNET_ENVIRONMENT = EnvironmentConfig(
    rest_base_url="https://api-testnet.bybit.com",
    ws_public_url="wss://stream-testnet.bybit.com/v5/public/spot",
    ws_private_url="wss://stream-testnet.bybit.com/v5/private",
)

# Verified in ADR-0002: demo REST/WS-private hosts differ from mainnet/testnet;
# demo public streams are served from the mainnet addresses.
DEMO_ENVIRONMENT = EnvironmentConfig(
    rest_base_url="https://api-demo.bybit.com",
    ws_public_url="wss://stream.bybit.com/v5/public/spot",
    ws_private_url="wss://stream-demo.bybit.com/v5/private",
)


class AppSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="APP_", env_file=".env", extra="ignore")

    name: str = "BKS Trading Robot"
    preview_mode: bool = False
    debug: bool = False
    host: str = "0.0.0.0"
    port: int = 8000
    log_level: str = "INFO"
    # Local frontend origins (Vite dev server / preview) allowed by CORS.
    cors_origins: tuple[str, ...] = (
        "http://localhost:5173",
        "http://127.0.0.1:5173",
        "http://localhost:4173",
        "http://127.0.0.1:4173",
    )


class DBSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    postgres_user: str = "bks_trading"
    # Local dev default only; real deployments override via env.
    postgres_password: SecretStr = Field(default=SecretStr("bks-trading-dev-password"))
    postgres_db: str = "bks_trading"
    # Host/port differ between local run (localhost:5435) and Docker (db:5432).
    postgres_host: str = "localhost"
    postgres_port: int = 5435
    # Pool sizing: pool_size + max_overflow must fit max_connections of the
    # server together with all background processes of this project.
    pool_size: int = Field(default=5, ge=1)
    max_overflow: int = Field(default=5, ge=0)
    # Short explicit failure is better than a long silent hang on pool exhaust.
    pool_timeout: int = Field(default=10, ge=1)
    pool_recycle: int = Field(default=1800, ge=0)

    @property
    def database_url(self) -> str:
        return URL.create(
            "postgresql+asyncpg",
            username=self.postgres_user,
            password=self.postgres_password.get_secret_value(),
            host=self.postgres_host,
            port=self.postgres_port,
            database=self.postgres_db,
        ).render_as_string(hide_password=False)


class BybitSettings(BaseSettings):
    # No env_prefix: field names already carry their full env name
    # (BYBIT_DEMO_API_KEY → bybit_demo_api_key), keeping env mapping explicit.
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    trading_mode: TradingMode = TradingMode.PAPER
    # Hard gate for the live mode: startup fails while this is false.
    live_trading_acknowledged: bool = False

    # Demo environment endpoints: defaults are the values verified against the
    # official docs (ADR-0002); env overrides exist for emergency changes only.
    bybit_demo_rest_url: str = DEMO_ENVIRONMENT.rest_base_url
    bybit_demo_ws_public_url: str = DEMO_ENVIRONMENT.ws_public_url
    bybit_demo_ws_private_url: str = DEMO_ENVIRONMENT.ws_private_url

    # Trading API keys per environment. No defaults on purpose: paper mode
    # needs no keys, other modes fail startup with a clear error without them.
    bybit_demo_api_key: SecretStr | None = None
    bybit_demo_api_secret: SecretStr | None = None
    bybit_testnet_api_key: SecretStr | None = None
    bybit_testnet_api_secret: SecretStr | None = None
    bybit_live_api_key: SecretStr | None = None
    bybit_live_api_secret: SecretStr | None = None

    # Public REST client resource limits: HTTP 600 req / 5 s / IP (ADR-0002),
    # so the concurrency cap stays far below the IP budget.
    bybit_http_timeout_seconds: float = Field(default=10.0, gt=0)
    bybit_http_max_concurrency: int = Field(default=10, ge=1)
    # Kline history is paged; the cap guards against runaway loops on
    # unexpected exchange behaviour (a full backfill span fits in 20 pages).
    bybit_klines_max_pages: int = Field(default=20, ge=1)

    # T2.1: recv window for signed private REST requests (ADR-0002 §4); the
    # same value bounds the allowed clock lag in the time-sync guard.
    bybit_recv_window_ms: int = Field(default=5000, gt=0, le=60_000)

    # MVP instrument universe (master plan §2) and instrument metadata cache
    # TTL; forced refresh happens after an exchange reject (spec §9).
    bybit_tracked_symbols: tuple[str, ...] = ("BTCUSDT", "ETHUSDT")
    bybit_instruments_ttl_seconds: float = Field(default=3600.0, gt=0)

    # Public WS worker (ADR-0002: app-level ping ~20 s; watchdog comfortably
    # above it; bounded queue so a slow consumer can never grow memory).
    bybit_ws_queue_maxsize: int = Field(default=10_000, ge=1)
    bybit_ws_ping_interval_seconds: float = Field(default=20.0, gt=0)
    bybit_ws_watchdog_timeout_seconds: float = Field(default=60.0, gt=0)

    # Private WS worker (T2.3): окно REST-сверки после обрыва/старта —
    # execution/list запрашивается с (now - lookback), чтобы поднять события,
    # пропущенные пока соединение лежало (спека §5.3).
    bybit_private_reconcile_lookback_seconds: int = Field(default=300, ge=1)

    # Reconciliation worker (T2.7): период разрешения UNKNOWN_SUBMISSION
    # (спека §8.3); startup-сверка (§8.4) выполняется один раз при старте.
    bybit_reconciliation_interval_seconds: int = Field(default=30, ge=1)
    bybit_private_rest_max_pages: int = Field(default=20, ge=1)

    @property
    def environment(self) -> EnvironmentConfig:
        """Resolve network endpoints for the configured trading mode."""
        if self.trading_mode == TradingMode.TESTNET:
            return TESTNET_ENVIRONMENT
        if self.trading_mode == TradingMode.DEMO:
            return EnvironmentConfig(
                rest_base_url=self.bybit_demo_rest_url,
                ws_public_url=self.bybit_demo_ws_public_url,
                ws_private_url=self.bybit_demo_ws_private_url,
            )
        return MAINNET_ENVIRONMENT

    @model_validator(mode="after")
    def validate_mode_requirements(self) -> "BybitSettings":
        """Fail-closed startup: every non-paper mode needs its own keys."""
        if self.trading_mode == TradingMode.LIVE and not self.live_trading_acknowledged:
            raise ValueError(
                "TRADING_MODE=live is blocked: set LIVE_TRADING_ACKNOWLEDGED=true "
                "explicitly to confirm the owner-approved live experiment (limits, "
                "separate key without withdrawal rights, kill switch)."
            )
        if self.trading_mode == TradingMode.DEMO and not (
            self.bybit_demo_api_key and self.bybit_demo_api_secret
        ):
            raise ValueError("TRADING_MODE=demo requires BYBIT_DEMO_API_KEY/BYBIT_DEMO_API_SECRET")
        if self.trading_mode == TradingMode.TESTNET and not (
            self.bybit_testnet_api_key and self.bybit_testnet_api_secret
        ):
            raise ValueError(
                "TRADING_MODE=testnet requires BYBIT_TESTNET_API_KEY/BYBIT_TESTNET_API_SECRET"
            )
        if self.trading_mode == TradingMode.LIVE and not (
            self.bybit_live_api_key and self.bybit_live_api_secret
        ):
            raise ValueError("TRADING_MODE=live requires BYBIT_LIVE_API_KEY/BYBIT_LIVE_API_SECRET")
        return self

    @model_validator(mode="after")
    def validate_environments_do_not_overlap(self) -> "BybitSettings":
        """Demo/testnet/live endpoints and keys must never intersect.

        Demo keys are issued inside the demo account and are not
        interchangeable with mainnet/testnet ones; sending a key to the
        wrong host fails at best and trades on the wrong environment at
        worst, so misconfiguration must fail startup (ADR-0002).
        """
        demo_rest_host = urlsplit(self.bybit_demo_rest_url).hostname or self.bybit_demo_rest_url
        for env_name, env in (("testnet", TESTNET_ENVIRONMENT), ("mainnet", MAINNET_ENVIRONMENT)):
            if demo_rest_host == env.rest_host:
                raise ValueError(
                    f"BYBIT_DEMO_REST_URL host '{demo_rest_host}' overlaps with the "
                    f"{env_name} host: demo and {env_name} endpoints must be different "
                    "environments (verified defaults exist; check env overrides)."
                )

        configured_keys = {
            label: secret.get_secret_value()
            for label, secret in (
                ("BYBIT_DEMO_API_KEY", self.bybit_demo_api_key),
                ("BYBIT_TESTNET_API_KEY", self.bybit_testnet_api_key),
                ("BYBIT_LIVE_API_KEY", self.bybit_live_api_key),
            )
            if secret
        }
        seen: dict[str, str] = {}
        for label, value in configured_keys.items():
            if value in seen:
                raise ValueError(
                    f"{label} duplicates {seen[value]}: the same API key must not be "
                    "configured for two environments (demo/testnet/live keys are "
                    "not interchangeable)."
                )
            seen[value] = label
        return self


class MarketDataSettings(BaseSettings):
    """Персистентность рыночных данных: очереди записи, батчи, retention (T1.5).

    Имена полей без env_prefix — полные имена переменных окружения,
    как в DB/Bybit-группах.
    """

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Bounded-очередь между consumer'ом WS и писателем в БД: переполнение
    # сбрасывает самое старое событие (как в ws_public), а не блокирует WS.
    market_data_write_queue_maxsize: int = Field(default=1000, ge=1)
    market_data_write_batch_size: int = Field(default=100, ge=1)
    market_data_write_flush_interval_seconds: float = Field(default=1.0, gt=0)
    # Метрики стакана пишутся не чаще одного раза за интервал на символ:
    # сырые дельты orderbook идут десятки раз в секунду, агрегатам это не нужно.
    market_data_orderbook_metrics_min_interval_seconds: float = Field(default=1.0, gt=0)
    market_data_orderbook_metrics_imbalance_depth: int = Field(default=5, ge=1)
    # Retention агрегатов стакана (OPEN_QUESTIONS п.4): дефолт 7 суток —
    # компактных метрик достаточно для краткосрочного анализа ликвидности;
    # сырые тики в MVP не хранятся вовсе.
    market_data_orderbook_metrics_retention_days: int = Field(default=7, ge=1)
    market_data_orderbook_metrics_cleanup_interval_seconds: float = Field(default=3600.0, gt=0)
    # Оперативный снапшот рынка (T1.6): глубина истории сделок в памяти и
    # сколько последних свечей поднимается из БД при восстановлении.
    market_data_recent_trades_maxlen: int = Field(default=100, ge=1)
    market_data_restore_candles_limit: int = Field(default=60, ge=1)
    # Порог актуальности данных для API-ответов (T1.7): source_time старше
    # порога -> is_stale=true. Свеча считается актуальной по времени закрытия.
    market_data_stale_after_seconds: float = Field(default=120.0, gt=0)


class StreamingSettings(BaseSettings):
    """Fan-out событий подписчикам (T1.6): throttle котировок, очереди.

    Имена полей без env_prefix — полные имена переменных окружения,
    как в DB/Bybit-группах.
    """

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Throttle котировок (market.ticker/kline/orderbook/trade) к подписчикам:
    # спека T1.6 ограничивает диапазон 2–5/с на пару; приоритетные каналы
    # (system.status, торговые) throttle не проходят.
    streaming_quotes_throttle_per_second: float = Field(default=3.0, ge=2.0, le=5.0)
    streaming_subscriber_queue_maxsize: int = Field(default=1000, ge=1)
    # Как часто pipeline сверяет статус WS-подключения и публикует
    # system.status при изменении.
    streaming_status_interval_seconds: float = Field(default=5.0, gt=0)
    # Bridge worker -> backend через Postgres LISTEN/NOTIFY (ADR-0003):
    # один канал, envelope в JSON; стакан обрезается до топ-уровней,
    # переполнение payload (>8KB лимита NOTIFY) — пропуск со счётчиком.
    streaming_notify_channel: str = "bks_events"
    streaming_notify_queue_maxsize: int = Field(default=5000, ge=1)
    streaming_notify_orderbook_levels: int = Field(default=20, ge=5, le=50)
    # Heartbeat WS /api/v1/stream: серверный ping и таймаут клиентских
    # сообщений (после него соединение закрывается).
    streaming_ws_heartbeat_interval_seconds: float = Field(default=15.0, gt=0)
    streaming_ws_client_timeout_seconds: float = Field(default=120.0, gt=0)


class RiskSettings(BaseSettings):
    """Лимиты и допуски риск-менеджера (спека §11); значения конфигурационные.

    Имена полей без env_prefix — полные имена переменных окружения,
    как в DB/Bybit-группах.
    """

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Максимальный размер заявки в валюте котировки (реальный MVP: 10 USDT).
    risk_max_order_notional: Decimal = Field(default=Decimal("10"), gt=0)
    # Одна логическая открытая позиция (спека §11).
    risk_max_open_positions: int = Field(default=1, ge=1)
    # Максимальный дневной реализованный убыток (реальный MVP: 1 USDT).
    risk_max_daily_loss: Decimal = Field(default=Decimal("1"), gt=0)
    # MVP: spot-only, без маржи/плеча — включение не стартует (спека §1).
    risk_leverage_allowed: bool = False
    risk_quote_asset: str = "USDT"
    # Допуски актуальности данных для риск-проверок (fail-closed, спека §11).
    risk_data_max_age_seconds: float = Field(default=120.0, gt=0)
    # Молчание приватного WS дольше порога = потерян (heartbeat, не last event).
    risk_private_stream_max_silence_seconds: float = Field(default=60.0, gt=0)
    # Час UTC, с которого начинается «торговый день» для лимита дневного убытка.
    risk_day_start_hour_utc: int = Field(default=0, ge=0, le=23)

    @model_validator(mode="after")
    def validate_no_leverage_in_mvp(self) -> "RiskSettings":
        """Плечо вне MVP: конфигурация с ним не должна стартовать."""
        if self.risk_leverage_allowed:
            raise ValueError(
                "RISK_LEVERAGE_ALLOWED=true is out of MVP scope: spot-only, "
                "no margin/leverage (spec §1, §11)."
            )
        return self


class AuthSettings(BaseSettings):
    """Единственный администратор; незаданный hash запрещает login."""

    model_config = SettingsConfigDict(env_prefix="AUTH_", env_file=".env", extra="ignore")
    admin_username: str = "admin"
    admin_password_hash: SecretStr | None = None
    session_seconds: int = Field(default=28800, ge=60, le=604800)
    login_max_attempts: int = Field(default=8, ge=1)
    login_window_seconds: int = Field(default=60, ge=1)
    allow_insecure_localhost: bool = True
    allow_insecure_http: bool = False
    session_recheck_seconds: float = Field(default=15.0, gt=0, le=15.0)


class TradingRuntimeSettings(BaseSettings):
    """Ручные команды отдельно включаются; live не поддерживается runtime API."""

    model_config = SettingsConfigDict(env_prefix="TRADING_", env_file=".env", extra="ignore")
    manual_orders_enabled: bool = False
    runtime_interval_seconds: float = Field(default=2.0, gt=0)
    paper_initial_usdt: Decimal = Field(default=Decimal("1000"), ge=0)
    portfolio_sample_seconds: int = Field(default=300, ge=60, le=3600)
    portfolio_history_max_points: int = Field(default=30000, ge=100, le=150000)
    bulk_command_limit: int = Field(default=100, ge=1, le=1000)


class NewsSettings(BaseSettings):
    """Лимиты отдельного news worker; включение задаётся реестром источников."""

    model_config = SettingsConfigDict(
        env_prefix="NEWS_",
        env_file=".env",
        extra="ignore",
        populate_by_name=True,
        env_nested_delimiter="__",
    )

    coingecko_demo_api_key: SecretStr | None = Field(
        default=None, validation_alias="COINGECKO_DEMO_API_KEY"
    )
    pipeline: ContextPolicy = Field(default_factory=ContextPolicy)

    refresh_seconds: float = Field(default=15.0, gt=0, allow_inf_nan=False)
    lease_check_seconds: float = Field(default=5.0, gt=0, allow_inf_nan=False)
    shutdown_grace_seconds: float = Field(default=10.0, gt=0, allow_inf_nan=False)
    stale_after_intervals: int = Field(default=3, ge=1)
    unavailable_after_errors: int = Field(default=3, ge=1)
    http_timeout_seconds: float = Field(default=30.0, gt=0, allow_inf_nan=False)
    http_max_connections: int = Field(default=16, ge=1)
    http_per_host_concurrency: int = Field(default=2, ge=1)
    http_max_response_bytes: int = Field(default=1_048_576, ge=1)
    raw_parser_max_bytes: int = Field(default=131_072, ge=1)
    raw_excerpt_chars: int = Field(default=2000, ge=1)
    http_max_redirects: int = Field(default=3, ge=0, le=10)
    max_attempts: int = Field(default=3, ge=1, le=10)
    retry_backoff_seconds: float = Field(default=0.5, ge=0, allow_inf_nan=False)
    max_retry_delay_seconds: float = Field(default=30.0, ge=0, allow_inf_nan=False)
    retry_jitter_fraction: float = Field(default=0.2, ge=0, le=1, allow_inf_nan=False)
    circuit_failure_threshold: int = Field(default=3, ge=1)
    circuit_cooldown_seconds: float = Field(default=60.0, gt=0, allow_inf_nan=False)


class AnalysisSettings(BaseSettings):
    """Local mock-analysis bounds; no production provider is selected."""

    model_config = SettingsConfigDict(env_prefix="ANALYSIS_", env_file=".env", extra="ignore")
    max_input_bytes: int = Field(default=65536, ge=1024, le=1048576)
    max_result_chars: int = Field(default=4000, ge=100, le=16000)
    mock_timeout_seconds: float = Field(default=5.0, gt=0, le=60, allow_inf_nan=False)


class Settings:
    """Aggregator for domain-specific settings groups."""

    def __init__(self) -> None:
        self.app = AppSettings()
        self.db = DBSettings()
        self.bybit = BybitSettings()
        self.observation = AccountObservationSettings()
        self.market_data = MarketDataSettings()
        self.streaming = StreamingSettings()
        self.risk = RiskSettings()
        self.auth = AuthSettings()
        self.trading = TradingRuntimeSettings()
        self.news = NewsSettings()
        self.analysis = AnalysisSettings()
        self.llm = LlmSettings()
        self.autopilot = AutopilotSettings()
        self.strategies = StrategyResearchSettings()
        if self.autopilot.all_strategy_demo:
            if (
                not self.autopilot.enabled
                or not self.strategies.enabled
                or not self.strategies.observe_legacy
                or not self.strategies.shadow_all_pairs
                or not self.strategies.selector_enabled
                or not set(STRATEGY_IDS).issubset(self.strategies.active)
                or self.bybit.environment.rest_base_url.rstrip("/") != "https://api-demo.bybit.com"
            ):
                raise ValueError(
                    "All-strategy execution requires the full journal and selector on Bybit DEMO."
                )
            self.autopilot = self.autopilot.model_copy(
                update={
                    "strategy_config_hash": strategy_configuration_hash(
                        self.strategies, self.autopilot.scalp, self.autopilot.target_notional
                    ),
                }
            )
        if self.strategies.enabled and (
            self.bybit.trading_mode != TradingMode.DEMO
            or self.app.preview_mode
            or self.observation.enabled
            or len(self.bybit.bybit_tracked_symbols) > 6
            or not set(self.strategies.markets).issubset(self.bybit.bybit_tracked_symbols)
            or (
                "orderbook_imbalance" in self.strategies.active
                and self.streaming.streaming_notify_orderbook_levels < 10
            )
        ):
            raise ValueError("Strategy research requires real DEMO, up to six pairs and L10 depth.")
        if self.autopilot.enabled and (
            self.bybit.trading_mode != TradingMode.DEMO
            or self.app.preview_mode
            or self.observation.enabled
            or (
                not self.trading.manual_orders_enabled
                and not (
                    self.autopilot.signal_mode == "scalp_shadow" and self.autopilot.watch_symbols
                )
            )
            or (self.autopilot.signal_mode == "llm" and not self.llm.enabled)
            or (self.autopilot.signal_mode != "llm" and self.trading.runtime_interval_seconds > 1)
            or (
                self.autopilot.signal_mode == "llm"
                and self.autopilot.trading_symbols != ("ETHUSDT",)
            )
            or not set((*self.autopilot.trading_symbols, *self.autopilot.watch_symbols)).issubset(
                self.bybit.bybit_tracked_symbols
            )
            or self.risk.risk_max_open_positions < self.autopilot.max_positions
        ):
            raise ValueError(
                "Autopilot requires real DEMO tracked pairs, sufficient position slots, "
                "enabled execution, ETHUSDT and LLM for llm mode, and no observation."
            )
        if self.autopilot.eth_demo_15_enabled and (
            self.risk.risk_max_order_notional != 10
            or self.risk.risk_max_open_positions != 1
            or self.risk.risk_max_daily_loss != 1
            or self.risk.risk_quote_asset != "USDT"
            or self.strategies.for_symbol("ETHUSDT").active != ("orderbook_imbalance",)
            or self.strategies.for_symbol("ETHUSDT").observe_legacy
        ):
            raise ValueError(
                "The 15 USDT ETH DEMO experiment requires only orderbook_imbalance, "
                "the 10 USDT general order limit, one position and a 1 USDT daily loss limit."
            )
        if self.app.preview_mode and (
            self.bybit.trading_mode != TradingMode.PAPER
            or self.db.postgres_db != "bks_trading_preview"
        ):
            raise ValueError("Preview requires paper mode and the isolated bks_trading_preview DB.")

    @property
    def verified_eth_demo_entry_max_order_notional(self) -> Decimal | None:
        """Risk cap for the opted-in, journal-verified ETH DEMO entries."""
        if self.autopilot.eth_demo_15_enabled:
            return self.autopilot.max_entry_notional
        return None


@lru_cache
def get_settings() -> Settings:
    return Settings()
