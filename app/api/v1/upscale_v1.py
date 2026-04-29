from __future__ import annotations

from typing import TYPE_CHECKING, List
from fastapi import APIRouter, UploadFile, File, Form, Request, Depends, HTTPException
from starlette.datastructures import UploadFile as StarletteUploadFile

from app.models import UploadRequest, UploadResponse, StatusResponse, TaskItemResponse

if TYPE_CHECKING:
    from app.services import ImageService

upscale_v1 = APIRouter()

def get_image_service(request: Request) -> ImageService:
    return request.app.state.image_service

@upscale_v1.post("/upload", response_model=UploadResponse)
async def upload_photo(
        request: Request,
        file: UploadFile | None = File(default=None),
        scale: int | None = Form(default=None),
        model_name: str | None = Form(default=None),
        model_version: str | None = Form(default=None),
        image_service: ImageService = Depends(get_image_service)
):
    try:
        if file is None:
            form = await request.form()
            file = form.get("file")
            if not isinstance(file, StarletteUploadFile):
                raise HTTPException(
                    status_code=400,
                    detail="Upload file is required. Send it as multipart/form-data field 'file'.",
                )

        if scale is None:
            scale = int(request.query_params.get("scale", 2))
        if model_name is None:
            model_name = request.query_params.get("model_name", "image_scale_l_x2")
        if model_version is None:
            model_version = request.query_params.get("model_version", "1")

        validated_data = UploadRequest(scale=scale)
        return await image_service.upload_photo(file, validated_data.scale, model_name, model_version)
    except HTTPException as he:
        raise he
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@upscale_v1.post("/cancelTasks", response_model=StatusResponse)
async def cancel_tasks(
        guids: List[str],
        image_service: ImageService = Depends(get_image_service)
):
    try:
        return await image_service.cancel_tasks(guids)
    except HTTPException as he:
        raise he
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@upscale_v1.post("/getTasks", response_model=List[TaskItemResponse])
async def get_tasks(
        guids: List[str],
        image_service: ImageService = Depends(get_image_service)
):
    try:
        return await image_service.get_tasks(guids)
    except HTTPException as he:
        raise he
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@upscale_v1.post("/downloadImages")
async def download_images(guids: List[str], image_service: ImageService = Depends(get_image_service)):
    try:
        if not guids:
            raise HTTPException(status_code=400, detail="Guids list cannot be empty")

        return await image_service.download_files(guids=guids)
    except HTTPException as he:
        raise he
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@upscale_v1.get("/downloadOriginalImage")
async def download_original_image(guid: str, image_service: ImageService = Depends(get_image_service)):
    try:
        return await image_service.download_original_image(guid=guid)
    except HTTPException as he:
        raise he
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

