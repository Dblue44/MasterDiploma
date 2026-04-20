import asyncio
import json
from redis.asyncio import Redis
from consumer.conf import logger, settings

def _norm(v):
    if v is None:
        return None
    if hasattr(v, "value"):
        v = v.value
    if isinstance(v, bool):
        return "true" if v else "false"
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
            logger.info("Redis service started successfully.")
        except Exception as e:
            logger.error(f"Failed to connect to Redis: {e}")
            raise

    async def stop(self):
        if self.client:
            await self.client.close()

    async def set_task_status(self, task_id: str, status: dict):
        if not self.client:
            raise RuntimeError("Redis client not initialized")

        safe = {k: _norm(v) for k, v in status.items() if _norm(v) is not None}
        if not safe:
            return

        channel = self._channel(task_id)

        await self.client.hmset(name=self._key(task_id), mapping=safe)

        await self.client.publish(channel, json.dumps(safe))

        logger.debug(f"Published status to channel {channel}: {safe}")

    async def get_task_status(self, task_id: str) -> dict:
        if not self.client:
            raise RuntimeError("Redis client not initialized")
        return await self.client.hgetall(self._key(task_id))

    async def task_exists(self, task_id: str) -> bool:
        if not self.client:
            raise RuntimeError("Redis client not initialized")
        return await self.client.exists(task_id)

    async def get_all_pending_kafka_tasks(self) -> list[tuple[str, dict]]:
        if not self.client:
            raise RuntimeError("Redis client not initialized")

        keys = await self.client.keys("*")
        pending_tasks = []

        for key in keys:
            data = await self.client.hgetall(self._key(key))
            if data.get("pending_kafka") == "True" or data.get("pending_kafka") is True:
                pending_tasks.append((key, data))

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

                raw_status = str(payload.get("status", "")).lower()

                if raw_status in ("cancel_requested", "cancelled"):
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
