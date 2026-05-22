import os
from functools import lru_cache
from pathlib import Path

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="",
        case_sensitive=True,
        extra="ignore",
    )

    SHARED_STORAGE_DIR: Path = Path(os.getenv("SHARED_STORAGE_DIR", "/shared"))

    # Middleware
    MIDDLEWARE_CORS: bool = True

    # Triton
    TRITON_SERVER_HOST: str = Field(default="localhost", validation_alias="TRITON_SERVER_HOST")
    TRITON_SERVER_PORT: int = Field(default=8101, validation_alias="TRITON_SERVER_PORT")
    TRITON_SERVER_URL: str | None = Field(default=None, validation_alias="TRITON_SERVER_URL")
    TRITON_BATCH_SIZE: int = Field(default=1, validation_alias="TRITON_BATCH_SIZE")
    TRITON_OVERLAP_SIZE: int = Field(default=32, validation_alias="TRITON_OVERLAP_SIZE")
    MIN_TRITON_IMAGE_SIZE: int = 256
    MAX_TRITON_IMAGE_SIZE: int = 256

    # Redis
    REDIS_SERVER: str = Field(default="localhost", validation_alias="REDIS_SERVER")
    REDIS_PORT: int = Field(default=6379, validation_alias="REDIS_PORT")
    REDIS_DB: int = Field(default=0, validation_alias="REDIS_DB")
    REDIS_CHECK_INTERVAL_SECONDS: int = Field(
        default=60,
        validation_alias="REDIS_CHECK_INTERVAL_SECONDS",
    )

    # Kafka
    KAFKA_TOPIC: str = Field(default="photo-tasks", validation_alias="KAFKA_TOPIC")
    KAFKA_BOOTSTRAP_SERVERS: str = Field(
        default="localhost:9092",
        validation_alias="KAFKA_BOOTSTRAP_SERVERS",
    )
    KAFKA_GROUP_ID: str = Field(default="photo-workers", validation_alias="KAFKA_GROUP_ID")
    KAFKA_CLIENT_ID: str = Field(default="photo-worker", validation_alias="KAFKA_CLIENT_ID")
    KAFKA_CONNECTION_DELAY: int = Field(default=60, validation_alias="KAFKA_CONNECTION_DELAY")

    UPLOAD_DIR: Path = SHARED_STORAGE_DIR / "uploads"
    RESULT_DIR: Path = SHARED_STORAGE_DIR / "results"

    SHARED_STORAGE_DIR.mkdir(parents=True, exist_ok=True)
    UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
    RESULT_DIR.mkdir(parents=True, exist_ok=True)

    MAX_CONSUMER_THREADS: int = Field(default=1, validation_alias="MAX_CONSUMER_THREADS")
    TASK_TIMEOUT_SECONDS: int = Field(default=360, validation_alias="TASK_TIMEOUT_SECONDS")

    @model_validator(mode="after")
    def set_triton_server_url(self):
        if self.TRITON_SERVER_URL is None:
            self.TRITON_SERVER_URL = f"{self.TRITON_SERVER_HOST}:{self.TRITON_SERVER_PORT}"
        return self


@lru_cache
def get_settings():
    return Settings()


settings = get_settings()
