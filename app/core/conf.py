import os
from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="",
        case_sensitive=True,
        extra="ignore",
    )

    SHARED_STORAGE_DIR: Path = Path(os.getenv("SHARED_STORAGE_DIR", "/shared"))

    # Uvicorn
    UVICORN_HOST: str = 'localhost'
    UVICORN_PORT: int = Field(default=8085, validation_alias="UVICORN_PORT")
    UVICORN_RELOAD: bool = True

    # FastAPI
    TITLE: str = 'FastAPI'
    VERSION: str = '1.0.0'
    DESCRIPTION: str = 'FastAPI'
    DOCS_URL: str | None = f'/docs'
    REDOCS_URL: str | None = f'/redocs'
    OPENAPI_URL: str | None = f'/openapi'

    # Middleware
    MIDDLEWARE_CORS: bool = True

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
    KAFKA_CONNECTION_DELAY: int = Field(default=60, validation_alias="KAFKA_CONNECTION_DELAY")

    UPLOAD_DIR: Path = SHARED_STORAGE_DIR / "uploads"
    RESULT_DIR: Path = SHARED_STORAGE_DIR / "results"

    SHARED_STORAGE_DIR.mkdir(parents=True, exist_ok=True)
    UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
    RESULT_DIR.mkdir(parents=True, exist_ok=True)


@lru_cache
def get_settings():
    return Settings()


settings = get_settings()
