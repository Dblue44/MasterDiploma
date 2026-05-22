import asyncio
import json
import os
import socket
from datetime import datetime, timezone
from pathlib import Path
from typing import Tuple
import cv2
import numpy as np
from aiokafka.errors import KafkaConnectionError
from pydantic import ValidationError
from aiokafka import AIOKafkaConsumer
from consumer.conf import logger, settings
from consumer.services import RedisService, TritonService
from consumer.services.triton_service import get_model_scale
from consumer.utils import TaskStatus, PhotoTask
from consumer.utils.image_operations import (
    UpscaledTritonTile,
    prepare_image_for_triton_tiles,
    stitch_upscaled_triton_tiles,
    triton_output_to_bgr_image,
)


def _now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)

async def mark_status(
    redis_service: RedisService,
    task_id: str,
    status: TaskStatus,
    **extra
) -> None:
    """
    Унифицированное обновление статуса задачи в Redis.

    Всегда проставляет:
    - status
    - updated_at (в миллисекундах)

    Остальные поля можно передавать через extra:
    error, started_at, end_at и т.д.
    """
    payload: dict = {
        "status": status,
        "updated_at": _now_ms(),
    }
    payload.update(extra)
    await redis_service.set_task_status(task_id, payload)

async def _should_cancel(redis_service: RedisService, task_id: str) -> bool:
    """
    Возвращает True, если для задачи запрошена отмена.

    Считаем, что отмена запрошена, если:
    - status == CANCEL_REQUESTED или CANCELLED
    - или поле 'cancel_requested' в Redis приводится к True.
    """
    status_data = await redis_service.get_task_status(task_id)
    if not status_data:
        # В Redis вообще ничего нет про эту задачу — считаем, что отмены нет.
        return False

    # Проверяем статус задачи
    raw_status = status_data.get("status")
    status_str = ""
    if isinstance(raw_status, TaskStatus):
        status_str = raw_status.value.lower()
    elif raw_status is not None:
        status_str = str(raw_status).lower()

    if status_str in (
        TaskStatus.CANCEL_REQUESTED.value,
        TaskStatus.CANCELLED.value,
    ):
        return True

    return False


def pad_small_image_to_min_size(
    img_bgr: np.ndarray,
    min_size: int = settings.MIN_TRITON_IMAGE_SIZE,
) -> np.ndarray:
    """
    Достраивает маленькое изображение до min_size x min_size без ресайза.

    Правила:
    - справа кладется исходное изображение, отраженное по горизонтали;
    - снизу кладется исходное изображение, отраженное по вертикали;
    - справа снизу кладется исходное изображение, отраженное по двум осям;
    - если одной копии не хватило, остаток остается нулевым.

    Изображения, у которых обе стороны уже не меньше min_size, возвращаются без изменений.
    """
    if img_bgr is None:
        raise ValueError("[ImageWorker] Cannot pad empty image")

    h_old, w_old = img_bgr.shape[:2]
    if h_old <= 0 or w_old <= 0:
        raise ValueError("[ImageWorker] Cannot pad image with empty dimension")

    target_h = max(h_old, min_size)
    target_w = max(w_old, min_size)
    if target_h == h_old and target_w == w_old:
        return img_bgr

    padded = np.zeros((target_h, target_w, img_bgr.shape[2]), dtype=img_bgr.dtype)
    padded[:h_old, :w_old] = img_bgr

    right_w = min(w_old, target_w - w_old)
    if right_w > 0:
        padded[:h_old, w_old:w_old + right_w] = np.flip(img_bgr, axis=1)[:, :right_w]

    bottom_h = min(h_old, target_h - h_old)
    if bottom_h > 0:
        padded[h_old:h_old + bottom_h, :w_old] = np.flip(img_bgr, axis=0)[:bottom_h, :]

    if right_w > 0 and bottom_h > 0:
        padded[h_old:h_old + bottom_h, w_old:w_old + right_w] = (
            np.flip(img_bgr, axis=(0, 1))[:bottom_h, :right_w]
        )

    return padded


def bgr_image_to_triton_input(img_bgr: np.ndarray) -> np.ndarray:
    """BGR uint8 HWC -> RGB float32 NCHW [0, 1]."""
    img = img_bgr.astype(np.float32) / 255.0
    img = np.transpose(img[:, :, [2, 1, 0]], (2, 0, 1))
    return np.expand_dims(img, axis=0).astype(np.float32, copy=False)


def resolve_output_scale(task_scale: int, model_name: str) -> int:
    model_scale = get_model_scale(model_name)
    if model_scale is None:
        return task_scale

    if model_scale != task_scale:
        logger.warning(
            f"[ImageWorker] Task scale {task_scale} differs from model scale {model_scale} "
            f"for model {model_name}; using model scale"
        )
    return model_scale


def resolve_triton_max_image_size(model_name: str) -> int:
    if model_name == "image_scale_l_x2":
        return 512
    if model_name == "image_scale_l_x4":
        return 512
    return settings.MAX_TRITON_IMAGE_SIZE


def postprocess_and_save_image(
    upscaled_tiles: list[UpscaledTritonTile],
    prepared_shape: Tuple[int, int],
    original_shape: Tuple[int, int],
    output_scale: int,
    output_path: Path,
) -> None:
    original_h, original_w = original_shape
    output_bgr = stitch_upscaled_triton_tiles(
        upscaled_tiles,
        output_shape=prepared_shape,
        scale=output_scale,
    )
    output_bgr = output_bgr[:original_h * output_scale, :original_w * output_scale]

    if not np.isfinite(output_bgr).all():
        non_finite_count = int(np.size(output_bgr) - np.count_nonzero(np.isfinite(output_bgr)))
        logger.warning(
            f"[ImageWorker] Triton output contains {non_finite_count} non-finite values; "
            "replacing them before save"
        )
        output_bgr = np.nan_to_num(output_bgr, nan=0.0, posinf=1.0, neginf=0.0)

    output_uint8 = (np.clip(output_bgr, 0.0, 1.0) * 255.0).round().astype(np.uint8)
    success = cv2.imwrite(str(output_path), output_uint8)
    if not success:
        raise ValueError(f"[ImageWorker] Failed to write final image to {output_path}")


async def consume_photos(redis_service: RedisService, triton_service: TritonService):
    connect_attempt = 0
    while True:
        connect_attempt += 1
        consumer_id = (
            f"{settings.KAFKA_CLIENT_ID}-{socket.gethostname()}-"
            f"{os.getpid()}-{connect_attempt}"
        )
        consumer = AIOKafkaConsumer(
            settings.KAFKA_TOPIC,
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            group_id=settings.KAFKA_GROUP_ID,
            client_id=consumer_id,
            session_timeout_ms=30000,
            heartbeat_interval_ms=10000,
            max_poll_interval_ms=300000,
            enable_auto_commit=True
        )
        started = False
        try:
            logger.info(f"[Consumer] Trying connect to Kafka as {consumer_id}.")
            await consumer.start()
            started = True
            logger.info(
                f"[Consumer] Kafka consumer started for topic: {settings.KAFKA_TOPIC}, "
                f"group: {settings.KAFKA_GROUP_ID}, client_id: {consumer_id}"
            )

            try:
                async for msg in consumer:
                    await handle_message(msg.value, redis_service, triton_service)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.exception(f"[Consumer] Unexpected error while consuming messages: {e}")
                await asyncio.sleep(settings.KAFKA_CONNECTION_DELAY)
        except asyncio.CancelledError:
            raise
        except KafkaConnectionError as e:
            logger.warning(f"[Consumer] Kafka unavailable: {e}")
            await asyncio.sleep(settings.KAFKA_CONNECTION_DELAY)
        except Exception as e:
            logger.exception(f"[Consumer] Unexpected error starting Kafka consumer: {e}")
            await asyncio.sleep(settings.KAFKA_CONNECTION_DELAY)
        finally:
            if started:
                await consumer.stop()
                logger.info(f"[Consumer] Kafka consumer stopped: {consumer_id}")


async def handle_message(
    value: bytes,
    redis_service: RedisService,
    triton_service: TritonService,
) -> None:
    """
    Processes a single Kafka message: parses JSON, creates a Photo Task, and starts the processing process.

    Args:
        value (bytes): Raw bytes of the message from Kafka.
        redis_service (RedisService): A service for updating statuses in Redis.
        triton_service (TritonService): Service for calling Triton Inference Server.
    Returns:
        None
    """
    global task
    try:
        data = json.loads(value.decode("utf-8"))
        task = PhotoTask(**data)
        cancel_event = asyncio.Event()
        await asyncio.wait_for(
            _process_message_internal(task, redis_service, triton_service, cancel_event),
            timeout=settings.TASK_TIMEOUT_SECONDS
        )
    except (json.JSONDecodeError, ValidationError) as e:
        logger.exception(f"Failed to parse incoming message: {e}")
    except asyncio.TimeoutError:
        msg = f"[Consumer] Task {task.task_id} processing timeout after {settings.TASK_TIMEOUT_SECONDS}s"
        await mark_status(
            redis_service,
            task.task_id,
            TaskStatus.FAILED,
            error=msg,
            end_at=_now_ms(),
        )
        logger.error(msg)
    except Exception as e:
        logger.exception(f"[ImageWorker] Error: {e}")


async def _process_message_internal(
    task: PhotoTask,
    redis_service: RedisService,
    triton_service: TritonService,
    cancel_event: asyncio.Event
) -> None:
    logger.info(f"Received task: {task.task_id}")

    if await _should_cancel(redis_service, task.task_id):
        msg = f"[ImageWorker] Task {task.task_id} cancelled"
        await mark_status(
            redis_service,
            task.task_id,
            TaskStatus.CANCELLED,
            debug_message=msg,
            end_at=_now_ms(),
        )
        return

    await _process_task(task, redis_service, triton_service, cancel_event)


async def _process_task(
        task: PhotoTask,
        redis_service: RedisService,
        triton_service: TritonService,
        cancel_event: asyncio.Event
) -> bool:
    """
        Reads the original photo, splits it into overlapping tiles,
        sends tile batches to Triton, and collects the output tiles back.
        and that makes it great in a "large-scale" map.

        Args:
            task (PhotoTask): Task data containing task_id, filename, and scale.
            redis_service (RedisService): A service for updating statuses in Redis.
            triton_service (TritonService): Service for calling Triton Inference Server.

        Returns:
            Success parameter
        """
    input_path = settings.UPLOAD_DIR / task.filename
    output_path = settings.RESULT_DIR / task.filename

    cancel_watch_task = asyncio.create_task(
        redis_service.wait_cancel_event(task.task_id, cancel_event)
    )

    logger.info(f"Start processing task: {task.task_id}")
    try:
        if await _should_cancel(redis_service, task.task_id):
            cancel_event.set()
            msg = f"[ImageWorker] Task {task.task_id} cancelled"
            await mark_status(
                redis_service,
                task.task_id,
                TaskStatus.CANCELLED,
                debug_message=msg,
                end_at=_now_ms(),
            )
            return True

        await mark_status(
            redis_service,
            task.task_id,
            TaskStatus.RUNNING,
            started_at=_now_ms(),
        )

        img_bgr = cv2.imread(str(input_path), cv2.IMREAD_COLOR)
        if img_bgr is None:
            msg = f"[ImageWorker] Cannot read image at {task.task_id}"
            await mark_status(
                redis_service,
                task.task_id,
                TaskStatus.FAILED,
                error=msg,
                end_at=_now_ms(),
            )
            return False

        try:
            output_scale = resolve_output_scale(task.scale, task.model_name)
            max_triton_image_size = resolve_triton_max_image_size(task.model_name)
            prepared = prepare_image_for_triton_tiles(
                img_bgr,
                min_size=settings.MIN_TRITON_IMAGE_SIZE,
                max_size=max_triton_image_size,
            )

            original_shape = prepared.original_shape
            prepared_shape = prepared.prepared_shape
            triton_inputs = prepared.inputs
            upscaled_tiles: list[UpscaledTritonTile] = []

            logger.info(f"Start processing task: {len(triton_inputs)} tiles")

            for index, triton_input in enumerate(triton_inputs):
                if cancel_event.is_set() or await _should_cancel(redis_service, task.task_id):
                    cancel_event.set()
                    msg = f"[ImageWorker] Task {task.task_id} cancelled"
                    await mark_status(
                        redis_service,
                        task.task_id,
                        TaskStatus.CANCELLED,
                        debug_message=msg,
                        end_at=_now_ms(),
                    )
                    return True

                logger.info(f"Infed: {index} tile for task: {task.task_id}")

                success, scaled = await triton_service.image_infer(
                    triton_input.batch,
                    model_name=task.model_name,
                    model_version=task.model_version,
                    request_id=f"{task.task_id}:{index}",
                    cancel_event=cancel_event,
                )

                logger.info(f"Complete infed: {index} tile for task: {task.task_id}. Original shape: {original_shape}. Prepared shape: {prepared_shape}")

                if not success or scaled is None:
                    cancel_event.set()
                    msg = f"[ImageWorker] Task {task.task_id} cancelled after Triton tile failure"
                    await mark_status(
                        redis_service,
                        task.task_id,
                        TaskStatus.CANCELLED,
                        debug_message=msg,
                        end_at=_now_ms(),
                    )
                    return True

                try:
                    tile_image = triton_output_to_bgr_image(scaled)
                except ValueError as e:
                    cancel_event.set()
                    msg = f"[ImageWorker] Task {task.task_id} cancelled after Triton tile failure: {e}"
                    await mark_status(
                        redis_service,
                        task.task_id,
                        TaskStatus.CANCELLED,
                        debug_message=msg,
                        end_at=_now_ms(),
                    )
                    return True

                upscaled_tiles.append(
                    UpscaledTritonTile(
                        image=tile_image,
                        x=triton_input.x,
                        y=triton_input.y,
                        size=triton_input.size,
                        artifact_margin=triton_input.artifact_margin,
                        crop_left=triton_input.crop_left,
                        crop_top=triton_input.crop_top,
                        crop_right=triton_input.crop_right,
                        crop_bottom=triton_input.crop_bottom,
                        valid_x=triton_input.valid_x,
                        valid_y=triton_input.valid_y,
                        valid_w=triton_input.valid_w,
                        valid_h=triton_input.valid_h,
                    )
                )

            postprocess_and_save_image(
                upscaled_tiles,
                prepared_shape=prepared_shape,
                original_shape=original_shape,
                output_scale=output_scale,
                output_path=output_path,
            )
        except ValueError as e:
            msg = str(e)
            await mark_status(
                redis_service,
                task.task_id,
                TaskStatus.FAILED,
                error=msg,
                end_at=_now_ms(),
            )
            logger.error(msg)
            return False

        await mark_status(
            redis_service,
            task.task_id,
            TaskStatus.COMPLETED,
            end_at=_now_ms(),
        )
        logger.info(f"[ImageWorker] Task {task.task_id} completed successfully.")

        return True
    except Exception as e:
        await mark_status(
            redis_service,
            task.task_id,
            TaskStatus.FAILED,
            error=str(e),
            end_at=_now_ms(),
        )
        logger.exception(f"[ImageWorker] Failed to process task {task.task_id}: {e}")
        return False
    finally:
        if cancel_watch_task and not cancel_watch_task.done():
            cancel_watch_task.cancel()
            try:
                await cancel_watch_task
            except asyncio.CancelledError:
                pass
            except Exception:
                pass
