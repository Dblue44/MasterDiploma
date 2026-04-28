import json
import asyncio

from app.logger import logger
from app.services.redis_service import RedisService
from app.services.socket_manager import ConnectionManager


async def redis_pubsub_listener(redis_service: RedisService, socket_manager: ConnectionManager):
    pattern = "task_update:*"
    prefix = "task_update:"

    while True:
        pubsub = None
        try:
            if redis_service.client is None:
                raise RuntimeError("Redis client not initialized")

            pubsub = redis_service.client.pubsub()
            await pubsub.psubscribe(pattern)
            logger.info(f"[RedisPubSub] Listening pattern: {pattern}")

            async for msg in pubsub.listen():
                if msg.get("type") != "pmessage":
                    continue

                channel = str(msg.get("channel", ""))
                if not channel.startswith(prefix):
                    logger.warning(f"[RedisPubSub] Unexpected channel: {channel}")
                    continue

                guid = channel.removeprefix(prefix)
                if not guid:
                    logger.warning("[RedisPubSub] Empty task id in channel")
                    continue

                try:
                    payload = json.loads(msg.get("data") or "{}")
                except json.JSONDecodeError:
                    logger.warning(f"[RedisPubSub] Invalid JSON payload for task {guid}: {msg.get('data')}")
                    continue

                out = json.dumps({"guid": guid, **payload})
                await socket_manager.broadcast(guid, out)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.exception(f"[RedisPubSub] Listener failed, reconnecting: {e}")
            await asyncio.sleep(1)
        finally:
            if pubsub is not None:
                try:
                    await pubsub.close()
                except Exception:
                    pass
