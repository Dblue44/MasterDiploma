import json
import asyncio
from typing import Literal

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, Field, StrictStr, ValidationError, field_validator

ws_router = APIRouter()

MAX_SUBSCRIPTION_GUIDS = 100


class SubscribeMessage(BaseModel):
    type: Literal["subscribe"]
    guids: list[StrictStr] = Field(..., min_length=1, max_length=MAX_SUBSCRIPTION_GUIDS)

    @field_validator("guids")
    @classmethod
    def validate_guids(cls, guids: list[str]) -> list[str]:
        if any(not guid.strip() for guid in guids):
            raise ValueError("guids must contain non-empty strings")
        return guids


@ws_router.websocket("/status")
async def websocket_endpoint(websocket: WebSocket):
    manager = websocket.app.state.socket_manager
    redis_service = websocket.app.state.redis_service
    await manager.connect(websocket)

    try:
        while True:
            raw = await websocket.receive_text()
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                await manager.send_json(websocket, {
                    "type": "error",
                    "detail": "Invalid JSON message",
                })
                continue

            if msg.get("type") != "subscribe":
                await manager.send_json(websocket, {
                    "type": "error",
                    "detail": "Unsupported message type",
                })
                continue

            try:
                subscribe_msg = SubscribeMessage.model_validate(msg)
            except ValidationError as e:
                await manager.send_json(websocket, {
                    "type": "error",
                    "detail": "Invalid subscribe message",
                    "errors": e.errors(include_context=False),
                })
                continue

            guids = set(subscribe_msg.guids)
            await manager.subscribe(websocket, guids)

            task_results = await asyncio.gather(
                *(redis_service.find_task(guid) for guid in guids)
            )
            for guid, task_data in zip(guids, task_results):
                if task_data is None:
                    await manager.send_json(websocket, {
                        "type": "error",
                        "guid": guid,
                        "detail": "Task not found",
                    })
                    continue

                await manager.send_json(websocket, {"guid": guid, **task_data})
    except WebSocketDisconnect:
        pass
    finally:
        await manager.disconnect(websocket)
