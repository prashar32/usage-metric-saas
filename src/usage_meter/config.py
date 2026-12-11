"""Runtime settings, read from environment variables and an optional .env file."""

from functools import lru_cache
from typing import Literal, Self

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

LogLevel = Literal["critical", "error", "warning", "info", "debug"]


class Settings(BaseSettings):
    """All settings, with local-development defaults.

    Connection budget: each uvicorn worker process has its own pool, so the API
    can open up to ``api_workers * db_pool_max`` connections. That must stay
    below Postgres ``max_connections`` (100 in docker-compose.yml), leaving room
    for the rollup worker, migrations and psql sessions.
    """

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # DSN for the restricted meter_app role. SecretStr keeps the password out of reprs and logs.
    app_database_url: SecretStr = SecretStr(
        "postgresql://meter_app:meter_app_dev@localhost:5432/usage_meter"
    )
    # DSN for meter_owner, the schema owner. Used by migrate and other commands
    # that work across tenants; never by the API.
    owner_database_url: SecretStr = SecretStr(
        "postgresql://meter_owner:meter_owner_dev@localhost:5432/usage_meter"
    )
    db_pool_min: int = Field(default=2, ge=0)
    db_pool_max: int = Field(default=10, ge=1)
    db_connect_timeout: float = Field(default=5.0, gt=0)
    # Longest a request waits for a pooled connection before answering 503.
    db_acquire_timeout: float = Field(default=5.0, gt=0)

    # 127.0.0.1 by default; docker-compose.yml sets 0.0.0.0 inside the container.
    api_host: str = "127.0.0.1"
    api_port: int = Field(default=8000, ge=1, le=65535)
    api_workers: int = Field(default=4, ge=1)

    # Ingest acceptance window: occurred_at must be no older than this. Also
    # decides which event partitions migrate (and later the worker) keep in place.
    accept_window_days: int = Field(default=35, ge=1)
    # Tolerated client clock skew: occurred_at may be this far in the future.
    future_skew_seconds: int = Field(default=300, ge=0)
    # Longest from..to range a usage query may span.
    usage_max_range_days: int = Field(default=400, ge=1)

    # Rollup worker: deltas folded per statement, and the pause when a fold
    # comes back less than full.
    worker_batch_size: int = Field(default=5000, ge=1)
    worker_idle_sleep: float = Field(default=0.5, gt=0)

    log_level: LogLevel = "info"

    @model_validator(mode="after")
    def _check_pool_bounds(self) -> Self:
        if self.db_pool_min > self.db_pool_max:
            raise ValueError("DB_POOL_MIN must not exceed DB_POOL_MAX")
        return self

    @property
    def max_api_connections(self) -> int:
        """Upper bound on connections the API can hold open at once."""
        return self.api_workers * self.db_pool_max


@lru_cache
def get_settings() -> Settings:
    return Settings()
