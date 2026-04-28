import os
from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    SHARED_STORAGE_DIR: Path = Path(os.getenv("SHARED_STORAGE_DIR", "/shared"))

    # Middleware
    MIDDLEWARE_CORS: bool = True

    # Triton
    TRITON_SERVER_HOST: str = 'localhost'
    TRITON_SERVER_PORT: int = 8101
    TRITON_SERVER_URL: str = f"{TRITON_SERVER_HOST}:{TRITON_SERVER_PORT}"
    TRITON_BATCH_SIZE: int = 1
    TRITON_OVERLAP_SIZE: int = 32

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

    MAX_CONSUMER_THREADS: int = 1
    TASK_TIMEOUT_SECONDS: int = 300


@lru_cache
def get_settings():
    return Settings()


settings = get_settings()
