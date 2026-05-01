from functools import lru_cache

from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class KafkaConsumerSettings(BaseModel):
    bootstrap_servers: str = "localhost:9092"
    topic_raw: str = "analytics.events.raw"
    group_id: str = "events-clickhouse-etl"
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = False
    poll_timeout_seconds: float = 1.0


class ClickHouseSettings(BaseModel):
    host: str = "localhost"
    port: int = 8123
    username: str = "default"
    password: str = ""
    database: str = "default"
    table: str = "events_raw"
    secure: bool = False


class EtlSettings(BaseModel):
    insert_batch_size: int = Field(default=1000, gt=0)
    flush_interval_seconds: float = Field(default=5.0, gt=0)
    create_table: bool = True


class Settings(BaseSettings):
    kafka: KafkaConsumerSettings = Field(default_factory=KafkaConsumerSettings)
    clickhouse: ClickHouseSettings = Field(default_factory=ClickHouseSettings)
    etl: EtlSettings = Field(default_factory=EtlSettings)

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_nested_delimiter="__",
        extra="ignore",
    )


@lru_cache
def get_settings() -> Settings:
    return Settings()
