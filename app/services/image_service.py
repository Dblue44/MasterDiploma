import asyncio
import os
import mimetypes
import struct
import tempfile
import uuid
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import List

from fastapi import UploadFile, HTTPException
from fastapi.responses import FileResponse
from starlette.background import BackgroundTask

from app.core import settings
from app.logger import logger
from app.models import UploadResponse, PhotoTask, StatusResponse
from .kafka_service import KafkaService
from .redis_service import RedisService
from app.utils.task_status import TaskStatus


def _now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def _save_upload_file(src_file, dst_path: Path, buffer_size: int = 1024 * 1024) -> int:
    src_file.seek(0)
    size = 0

    with open(dst_path, "wb") as out_file:
        while True:
            chunk = src_file.read(buffer_size)
            if not chunk:
                break
            out_file.write(chunk)
            size += len(chunk)

    return size


def _read_exact(file_obj, size: int) -> bytes:
    data = file_obj.read(size)
    if len(data) != size:
        raise ValueError("Invalid image file")
    return data


def _jpeg_size(file_obj) -> tuple[int, int]:
    while True:
        marker_prefix = file_obj.read(1)
        if not marker_prefix:
            break
        if marker_prefix != b"\xFF":
            continue

        marker = file_obj.read(1)
        while marker == b"\xFF":
            marker = file_obj.read(1)
        if not marker or marker in {b"\xD9", b"\xDA"}:
            break

        segment_length = struct.unpack(">H", _read_exact(file_obj, 2))[0]
        if segment_length < 2:
            raise ValueError("Invalid image file")

        if marker in {
            b"\xC0", b"\xC1", b"\xC2", b"\xC3",
            b"\xC5", b"\xC6", b"\xC7",
            b"\xC9", b"\xCA", b"\xCB",
            b"\xCD", b"\xCE", b"\xCF",
        }:
            _read_exact(file_obj, 1)
            height, width = struct.unpack(">HH", _read_exact(file_obj, 4))
            return height, width

        file_obj.seek(segment_length - 2, os.SEEK_CUR)

    raise ValueError("Invalid image file")


def _get_image_size(path: Path) -> tuple[int, int]:
    with open(path, "rb") as file_obj:
        signature = file_obj.read(32)
        file_obj.seek(0)

        if signature.startswith(b"\x89PNG\r\n\x1a\n"):
            file_obj.seek(16)
            width, height = struct.unpack(">II", _read_exact(file_obj, 8))
            return height, width

        if signature.startswith(b"\xFF\xD8"):
            file_obj.seek(2)
            return _jpeg_size(file_obj)

    raise ValueError("Invalid image file")


def _safe_remove(path: Path) -> None:
    try:
        path.unlink(missing_ok=True)
    except Exception:
        pass


def _download_filename(guid: str, filename: str, scale: int) -> str:
    storage_filename = _storage_filename(filename)
    if storage_filename.startswith(f"{guid}_"):
        return f"x{scale}_{storage_filename.removeprefix(f'{guid}_')}"
    if storage_filename.startswith(guid):
        return f"x{scale}_{storage_filename.removeprefix(guid).lstrip('_')}"
    return f"x{scale}_{storage_filename}"


def _storage_filename(filename: str) -> str:
    return Path(filename.replace("\\", "/")).name


def _original_download_filename(guid: str, filename: str) -> str:
    storage_filename = _storage_filename(filename)
    if storage_filename.startswith(f"{guid}_"):
        return f"low_{storage_filename.removeprefix(f'{guid}_')}"
    if storage_filename.startswith(guid):
        return f"low_{storage_filename.removeprefix(guid).lstrip('_')}"
    return f"low_{storage_filename}"


def _existing_result_files(task_files: list[tuple[str, str, int]]) -> tuple[list[tuple[Path, str]], list[str]]:
    files_to_download: list[tuple[Path, str]] = []
    missing: list[str] = []

    for guid, filename, scale in task_files:
        file_path = settings.RESULT_DIR / _storage_filename(filename)
        if not file_path.exists():
            missing.append(guid)
            continue

        files_to_download.append((file_path, _download_filename(guid, filename, scale)))

    return files_to_download, missing


def _create_zip_archive(files_to_zip: list[tuple[Path, str]]) -> str:
    tmp_fd, tmp_zip_path = tempfile.mkstemp(suffix=".zip")
    os.close(tmp_fd)

    try:
        with zipfile.ZipFile(tmp_zip_path, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
            for file_path, arcname in files_to_zip:
                zf.write(str(file_path), arcname=arcname)
    except Exception:
        _safe_remove(Path(tmp_zip_path))
        raise

    return tmp_zip_path


TERMINAL_STATUSES = {
    TaskStatus.COMPLETED.value,
    TaskStatus.FAILED.value,
    TaskStatus.CANCELLED.value,
}


MIN_IMAGE_DIMENSION = 20
MAX_IMAGE_ASPECT_RATIO = 5


def _validate_image_dimensions(width: int, height: int) -> None:
    if width < MIN_IMAGE_DIMENSION or height < MIN_IMAGE_DIMENSION:
        logger.warning("Image dimensions too small")
        raise HTTPException(status_code=400, detail="IMAGE_SIZE_ERROR")

    if width > 1020 or height > 920:
        logger.warning("Image pixel count too large")
        raise HTTPException(status_code=400, detail="IMAGE_SIZE_ERROR")

    shorter_side = min(width, height)
    longer_side = max(width, height)
    if longer_side / shorter_side > MAX_IMAGE_ASPECT_RATIO:
        logger.warning("Image aspect ratio too large")
        raise HTTPException(status_code=400, detail="IMAGE_SIZE_ERROR")


class ImageService:
    def __init__(self, kafka_service: KafkaService, redis_service: RedisService):
        self.kafka = kafka_service
        self.redis = redis_service

    async def upload_photo(self, file: UploadFile, scale: int, model_name: str, model_version: str) -> UploadResponse:
        logger.info(f"Uploading photo: {file.filename}, scale: {scale}")

        task_id = str(uuid.uuid4())
        filename = f"{task_id}_{file.filename}"
        save_path = settings.UPLOAD_DIR / filename

        logger.debug(f"Saving uploaded file to: {save_path}")
        try:
            file_size = await asyncio.to_thread(_save_upload_file, file.file, save_path)
            height, width = await asyncio.to_thread(_get_image_size, save_path)
        except ValueError:
            logger.error("Cannot extract image metadata from uploaded file")
            await asyncio.to_thread(_safe_remove, save_path)
            raise HTTPException(status_code=400, detail="Invalid image file")
        except OSError as e:
            logger.error(f"Failed to save uploaded file to disk: {e}")
            await asyncio.to_thread(_safe_remove, save_path)
            raise HTTPException(status_code=500, detail="Failed to save uploaded file")
        except Exception as e:
            logger.exception(f"Unexpected error while saving uploaded file: {e}")
            await asyncio.to_thread(_safe_remove, save_path)
            raise HTTPException(status_code=500, detail="Failed to process uploaded file")
        finally:
            await file.close()

        try:
            _validate_image_dimensions(width, height)

            task = PhotoTask(task_id=task_id, filename=filename, scale=scale, model_name=model_name, model_version=model_version)
            task_status_payload = {
                "filename": filename,
                "scale": scale,
                "model_name": model_name,
                "model_version": model_version,
                "file_size": file_size,
                "width": width,
                "height": height,
            }

            try:
                logger.info(f"Trying to send task {task_id} to Kafka")
                await self.kafka.send_task(settings.KAFKA_TOPIC, task.model_dump())
                logger.info(f"Task {task_id} successfully sent to Kafka")
            except Exception as e:
                logger.error(f"Failed to send task {task_id} to Kafka: {e}")
                try:
                    await self.redis.set_task_status(task_id, {
                        "status": TaskStatus.SENDING.value,
                        "pending_kafka": True,
                        "error": str(e),
                        **task_status_payload,
                    })
                except Exception as redis_error:
                    logger.exception(
                        f"Failed to persist pending Kafka task {task_id} to Redis: {redis_error}"
                    )
                return UploadResponse(guid=task_id, name=file.filename, status=TaskStatus.QUEUED.value, upscale=str(scale))

            try:
                await self.redis.set_task_status(task_id, {
                    "status": TaskStatus.QUEUED.value,
                    "started_at": _now_ms(),
                    "pending_kafka": False,
                    "error": "",
                    **task_status_payload,
                })
            except Exception as e:
                logger.exception(f"Task {task_id} was sent to Kafka, but Redis update failed: {e}")

            return UploadResponse(guid=task_id, name=file.filename, status=TaskStatus.QUEUED.value, upscale=str(scale))
        except HTTPException:
            await asyncio.to_thread(_safe_remove, save_path)
            raise
        except Exception:
            await asyncio.to_thread(_safe_remove, save_path)
            raise

    async def get_status(self, task_id: str) -> dict:
        logger.debug(f"Getting status for task: {task_id}")
        task = await self.redis.find_task(task_id)
        if task is None:
            logger.warning(f"Task not found: {task_id}")
            raise HTTPException(status_code=404, detail="Task not found")
        return task

    async def cancel_tasks(self, task_ids: list[str]) -> StatusResponse:
        for task_id in task_ids:
            task_data = await self.redis.find_task(task_id)
            current_status = str(task_data.get("status", "")).lower() if task_data else ""
            if current_status in TERMINAL_STATUSES:
                logger.info(f"Skip cancel for terminal task {task_id}: {current_status}")
                continue

            await self.redis.set_task_status(task_id, {
                "status": TaskStatus.CANCEL_REQUESTED.value,
            })
        return StatusResponse(status=TaskStatus.CANCEL_REQUESTED)

    async def get_tasks(self, task_ids: list[str]) -> list[dict[str, str]]:
        result: list[dict[str, str]] = []

        for task_id in task_ids:
            task_data = await self.redis.find_task(task_id)
            if task_data is None:
                logger.warning(f"Task not found in Redis: {task_id}")
                continue

            status = task_data.get("status", TaskStatus.QUEUED.value)

            result.append({task_id: status})

        return result

    async def download_files(self, guids: List[str]) -> FileResponse:
        """
        Получает имена файлов из Redis, проверяет наличие результатов и отдает
        один файл напрямую или несколько файлов ZIP-архивом.
        """
        logger.debug(f"[Download] Try get images by task IDs: {guids}")

        missing: list[str] = []
        task_files: list[tuple[str, str, int]] = []

        tasks = await asyncio.gather(*(self.redis.find_task(guid) for guid in guids))
        for guid, task_data in zip(guids, tasks):
            filename = task_data.get("filename") if task_data else None
            scale = task_data.get("scale") if task_data else None
            if not filename or scale is None:
                missing.append(guid)
                continue

            task_files.append((guid, filename, int(scale)))

        files_to_download, missing_files = await asyncio.to_thread(_existing_result_files, task_files)
        missing.extend(missing_files)

        if missing:
            logger.warning(f"[Download] Missing results for tasks: {missing}")
            raise HTTPException(
                status_code=404,
                detail={"message": "Some results not found", "missing": missing}
            )

        if not files_to_download:
            raise HTTPException(status_code=404, detail="No files to archive")

        if len(files_to_download) == 1:
            file_path, filename = files_to_download[0]
            return FileResponse(
                path=str(file_path),
                filename=filename,
                media_type=mimetypes.guess_type(str(file_path))[0] or "application/octet-stream",
            )

        tmp_zip_path = await asyncio.to_thread(_create_zip_archive, files_to_download)
        archive_name = f"images_{datetime.now().strftime('%Y-%m-%d_%H-%M-%S')}.zip"

        return FileResponse(
            path=tmp_zip_path,
            filename=archive_name,
            media_type="application/zip",
            background=BackgroundTask(_safe_remove, Path(tmp_zip_path))
        )

    async def download_original_image(self, guid: str) -> FileResponse:
        logger.debug(f"[DownloadOriginal] Single image by task_id={guid}")

        task_data = await self.redis.find_task(guid)
        filename = task_data.get("filename") if task_data else None
        if not filename:
            logger.warning(f"[DownloadOriginal] Result not found for task {guid}")
            raise HTTPException(status_code=404, detail="Result not found")

        file_path = settings.UPLOAD_DIR / _storage_filename(filename)
        exists = await asyncio.to_thread(file_path.exists)
        if not exists:
            logger.warning(f"[DownloadOriginal] File missing on disk: {file_path}")
            raise HTTPException(status_code=404, detail="File not found")

        mime, _ = mimetypes.guess_type(str(file_path))
        mime = mime or "application/octet-stream"

        return FileResponse(
            path=str(file_path),
            filename=_original_download_filename(guid, filename),
            media_type=mime
        )

    async def get_image_file(self, task_id: str) -> tuple[Path, str]:
        logger.debug(f"Get image info for task: {task_id}")
        task_data = await self.redis.find_task(task_id)
        filename = task_data.get("filename") if task_data else None
        if not filename:
            logger.warning(f"File not found for task: {task_id}")
            raise HTTPException(status_code=404, detail="Result not found")

        file_path = settings.RESULT_DIR / _storage_filename(filename)
        exists = await asyncio.to_thread(file_path.exists)
        if not exists:
            logger.warning(f"File missing on disk: {file_path}")
            raise HTTPException(status_code=404, detail="File not found")

        return file_path, filename
