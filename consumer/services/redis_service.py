import asyncio
import json
from typing import Any

from redis.asyncio import Redis
from consumer.conf import logger, settings
from consumer.utils import TaskStatus


def _norm(v):
    if v is None:
        return None
    if hasattr(v, "value"):
        v = v.value
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v) if not isinstance(v, (int, float, bytes)) else v


def _is_cancel_requested(payload: dict) -> bool:
    raw_status = str(payload.get("status", "")).lower()
    if raw_status in (
        TaskStatus.CANCEL_REQUESTED.value,
        TaskStatus.CANCELLED.value,
    ):
        return True

    return str(payload.get("cancel_requested", "")).lower() == "true"

async def _hset_fields(client: Redis, name: str, mapping: dict[str, Any]) -> None:
    pipe = client.pipeline(transaction=False)
    for field, value in mapping.items():
        await pipe.hset(name=name, key=field, value=value)
    await pipe.execute()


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
            logger.info("Redis service started successfully.")
        except Exception as e:
            logger.error(f"Failed to connect to Redis: {e}")
            raise

    async def stop(self):
        if self.client:
            await self.client.close()

    async def set_task_status(self, task_id: str, status: dict):
        client = self._require()

        safe = {}
        for key, value in status.items():
            normalized = _norm(value)
            if normalized is not None:
                safe[key] = normalized
        if not safe:
            return

        channel = self._channel(task_id)

        await _hset_fields(client, self._key(task_id), safe)

        await client.publish(channel, json.dumps(safe))

        logger.debug(f"Published status to channel {channel}: {safe}")

    def _require(self) -> Redis:
        if self.client is None:
            raise RuntimeError("Redis client not initialized")
        return self.client

    async def get_task_status(self, task_id: str) -> dict:
        client = self._require()
        return await client.hgetall(self._key(task_id))

    async def task_exists(self, task_id: str) -> bool:
        client = self._require()
        return (await client.exists(self._key(task_id))) > 0

    async def get_all_pending_kafka_tasks(self) -> list[tuple[str, dict]]:
        client = self._require()
        pending_tasks = []

        async for key in client.scan_iter(match="task:*"):
            data = await client.hgetall(key)
            if str(data.get("pending_kafka", "")).lower() == "true":
                pending_tasks.append((key.removeprefix("task:"), data))

        return pending_tasks

    async def wait_cancel_event(self, task_id: str, cancel_event: asyncio.Event) -> None:
        """
        Подписывается на канал task_update:{task_id} и ставит cancel_event,
        когда приходит cancel_requested / cancelled или cancel_requested=true.
        """
        if not self.client:
            raise RuntimeError("Redis client not initialized")

        channel = self._channel(task_id)
        pubsub = self.client.pubsub()

        try:
            await pubsub.subscribe(channel)
            current_status = await self.get_task_status(task_id)
            if _is_cancel_requested(current_status):
                cancel_event.set()
                return

            async for msg in pubsub.listen():
                if msg.get("type") != "message":
                    continue

                data = msg.get("data")
                if not data:
                    continue

                try:
                    payload = json.loads(data)
                except Exception:
                    payload = {}

                if _is_cancel_requested(payload):
                    cancel_event.set()
                    return
        finally:
            try:
                await pubsub.unsubscribe(channel)
            except Exception:
                pass
            try:
                await pubsub.close()
            except Exception:
                pass
