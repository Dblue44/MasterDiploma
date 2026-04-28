# app/services/redis_service.py
import json
from typing import Any

from redis.asyncio import Redis
from app.logger import logger
from app.core import settings

def _to_str_bool(v: bool) -> str:
    return "true" if v else "false"

def _norm(v):
    if v is None:
        return None
    if hasattr(v, "value"):  # Enum
        v = v.value
    if isinstance(v, bool):
        return _to_str_bool(v)
    return str(v) if not isinstance(v, (int, float, bytes)) else v

class RedisService:
    def __init__(self):
        self.client = None

    @staticmethod
    def _key(task_id: str) -> str:
        return f"task:{task_id}"

    @staticmethod
    def _channel(task_id: str) -> str:
        return f"task_update:{task_id}"

    async def start(self):
        try:
            self.client = Redis(
                host=settings.REDIS_SERVER,
                port=settings.REDIS_PORT,
                db=settings.REDIS_DB,
                decode_responses=True
            )
            await self.client.ping()
            logger.info("[REDIS] Redis service started successfully.")
        except Exception as e:
            logger.error(f"[REDIS] Failed to connect to Redis: {e}")
            raise

    async def stop(self):
        if self.client:
            await self.client.close()
            logger.info("[REDIS] Redis service stopped successfully.")

    def _require(self) -> Redis:
        if self.client is None:
            raise RuntimeError("[REDIS] Redis client not initialized")
        return self.client

    async def set_task_status(self, task_id: str, data: dict, *, publish: bool = True):
        client = self._require()

        safe = {k: _norm(v) for k, v in data.items() if _norm(v) is not None}
        if not safe:
            return

        await client.hset(name=self._key(task_id), mapping=safe)

        if publish:
            await client.publish(self._channel(task_id), json.dumps(safe))

    async def get_task(self, task_id: str) -> dict[str, Any]:
        r = self._require()
        return await r.hgetall(self._key(task_id))

    async def find_task(self, task_id: str) -> dict[str, Any] | None:
        task = await self.get_task(task_id)
        return task or None

    async def require_task(self, task_id: str) -> dict[str, Any]:
        task = await self.find_task(task_id)
        if task is None:
            raise KeyError(task_id)
        return task

    async def task_exists(self, task_id: str) -> bool:
        return await self.find_task(task_id) is not None

    async def get_all_pending_kafka_tasks(self) -> list[tuple[str, dict]]:
        client = self._require()
        pending_tasks = []

        async for key in client.scan_iter(match="task:*"):
            data = await client.hgetall(key)
            if str(data.get("pending_kafka", "")).lower() == "true":
                pending_tasks.append((key.removeprefix("task:"), data))

        return pending_tasks
