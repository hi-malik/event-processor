from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/events"
    redis_url: str = "redis://localhost:6379/0"

    stream_name: str = "transactions"
    dlq_stream_name: str = "transactions_dlq"
    consumer_group: str = "processors"
    consumer_name: str = "worker-1"

    # Each XREADGROUP call pulls at most this many messages.
    batch_size: int = 64
    # How long a message can sit in the PEL before being reclaimed.
    reclaim_idle_ms: int = 30_000
    # Max in-process retry attempts per message before sending to DLQ.
    max_delivery_attempts: int = 5

    currency_api_url: str = "http://localhost:8080/rates"
    currency_request_timeout_s: float = 2.0

    log_level: str = "INFO"
    metrics_port: int = 9100


@lru_cache
def get_settings() -> Settings:
    return Settings()
