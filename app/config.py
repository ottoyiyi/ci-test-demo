from functools import lru_cache
from arq.connections import RedisSettings
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    DATABASE_URL: str = "postgresql+asyncpg://crawler:crawler_secret@db:5432/crawler_db"
    REDIS_URL: str = "redis://redis:6379/0"
    OUTPUT_DIR: str = "/app/outputs"

    MAX_URLS_PER_TASK: int = 50
    MAX_CONCURRENT_PAGES: int = 5
    WORKER_CONCURRENT_TASKS: int = 1
    PAGE_TIMEOUT_MS: int = 15000
    TASK_TIMEOUT_SECONDS: int = 1800

    BROWSER_RECYCLE_AFTER_TASKS: int = 30
    FILE_RETENTION_HOURS: int = 24

    CANCEL_FLAG_TTL_SECONDS: int = 86400
    TASK_LEASE_TTL_SECONDS: int = 30
    SSRF_DNS_CHECK: bool = True

    @property
    def arq_redis_settings(self) -> RedisSettings:
        return RedisSettings.from_dsn(self.REDIS_URL)


@lru_cache
def get_settings() -> Settings:
    return Settings()
