from pydantic import BaseModel, RootModel

from app.utils.task_status import TaskStatus

class UploadResponse(BaseModel):
    guid: str
    name: str
    status: str
    upscale: str

class StatusResponse(BaseModel):
    status: TaskStatus
    error: str | None = None

class CancelResponse(BaseModel):
    result: bool
    error: str | None = None

class DownloadResponse(BaseModel):
    file_path: str
    filename: str

class TaskItemResponse(RootModel[dict[str, TaskStatus]]):
    pass
