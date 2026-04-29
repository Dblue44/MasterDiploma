import asyncio
from typing import Optional

from app.core import settings
from app.logger import logger
from app.services.kafka_service import KafkaService
from app.services.redis_service import RedisService
from app.utils.task_status import TaskStatus


async def retry_pending_tasks(kafka_service: KafkaService, redis_service: RedisService) -> None:
    logger.info("Starting retry pending tasks worker")

    while True:
        try:
            await process_pending_tasks(kafka_service, redis_service)
        except Exception as e:
            logger.exception(f"Unexpected error while processing pending tasks: {e}")

        await asyncio.sleep(settings.REDIS_CHECK_INTERVAL_SECONDS)


async def process_pending_tasks(kafka_service: KafkaService, redis_service: RedisService) -> None:
    pending_tasks = await redis_service.get_all_pending_kafka_tasks()
    if not pending_tasks:
        return

    if not kafka_service.connected:
        logger.warning(
            f"Kafka is not connected. {len(pending_tasks)} pending task(s) are waiting for retry."
        )
        return

    logger.info(f"Found {len(pending_tasks)} pending Kafka task(s) for retry.")

    for task_id, task_data in pending_tasks:
        if task_data.get("status") != TaskStatus.SENDING.value:
            continue

        task_payload = build_task_payload(task_id, task_data)
        if task_payload is None:
            logger.error(f"Skipping retry for task {task_id}: incomplete task data.")
            continue

        try:
            await kafka_service.send_task(settings.KAFKA_TOPIC, task_payload)
            await redis_service.set_task_status(task_id, {
                "status": TaskStatus.QUEUED.value,
                "pending_kafka": False,
                "error": "",
            })
            logger.info(f"Successfully resent task {task_id} to Kafka.")
        except Exception as e:
            logger.error(f"Failed to resend task {task_id} to Kafka: {e}")


def build_task_payload(task_id: str, task_data: dict) -> Optional[dict]:
    filename = task_data.get("filename")
    scale = task_data.get("scale")
    model_name = task_data.get("model_name")
    model_version = task_data.get("model_version")

    if not filename or not scale or not model_name or not model_version:
        logger.error(f"Incomplete task data for {task_id}: {task_data}")
        return None

    return {
        "task_id": task_id,
        "filename": filename,
        "scale": int(scale),
        "model_name": model_name,
        "model_version": model_version,
    }
