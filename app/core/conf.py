import os
from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    SHARED_STORAGE_DIR: Path = Path(os.getenv("SHARED_STORAGE_DIR", "/shared"))

    # Uvicorn
    UVICORN_HOST: str = 'localhost'
    UVICORN_PORT: int = 8085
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
    REDIS_SERVER: str = "localhost"
    REDIS_PORT: int = 6379
    REDIS_DB: int = 0
    REDIS_CHECK_INTERVAL_SECONDS: int = 60

    # Kafka
    KAFKA_TOPIC: str = "photo-tasks"
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    UPLOAD_DIR: Path = SHARED_STORAGE_DIR / "uploads"
    RESULT_DIR: Path = SHARED_STORAGE_DIR / "results"
    KAFKA_CONNECTION_DELAY: int = 60

    SHARED_STORAGE_DIR.mkdir(parents=True, exist_ok=True)
    UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
    RESULT_DIR.mkdir(parents=True, exist_ok=True)


@lru_cache
def get_settings():
    return Settings()


settings = get_settings()
