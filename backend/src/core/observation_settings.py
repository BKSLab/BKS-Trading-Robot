"""Independent opt-in settings for account reads; never enables execution."""

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class AccountObservationSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="BYBIT_OBSERVATION_", env_file=".env", extra="ignore"
    )

    enabled: bool = False
    interval_seconds: float = Field(
        default=30.0,
        ge=1,
        allow_inf_nan=False,
        validation_alias="BYBIT_OBSERVATION_REFRESH_SECONDS",
    )
    freshness_seconds: float = Field(
        default=90.0,
        ge=1,
        allow_inf_nan=False,
        validation_alias="BYBIT_OBSERVATION_STALE_AFTER_SECONDS",
    )
