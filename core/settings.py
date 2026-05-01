from functools import lru_cache

from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class AppSettings(BaseModel):
    name: str = "events-ingestion-service"
    env: str = "local"
    debug: bool = False
    host: str = "0.0.0.0"
    port: int = 8000


class ApiSettings(BaseModel):
    v1_prefix: str = "/api/v1"
    api_keys: list[str] = Field(default_factory=lambda: ["local-dev-token"])


class KafkaSettings(BaseModel):
    bootstrap_servers: str = "localhost:9092"
    topic_raw: str = "analytics.events.raw"
    client_id: str = "events-ingestion-service"


class LimitsSettings(BaseModel):
    max_batch_size: int = 500
    max_event_properties_size_bytes: int = 16_384


class Settings(BaseSettings):
    app: AppSettings = Field(default_factory=AppSettings)
    api: ApiSettings = Field(default_factory=ApiSettings)
    kafka: KafkaSettings = Field(default_factory=KafkaSettings)
    limits: LimitsSettings = Field(default_factory=LimitsSettings)

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_nested_delimiter="__",
        extra="ignore",
    )


@lru_cache
def get_settings() -> Settings:
    return Settings()
