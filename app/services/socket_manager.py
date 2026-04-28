# app/services/socket_manager.py
import asyncio
import json
from typing import Dict, Set

from fastapi import WebSocket

QUEUE_STOP = object()
QUEUE_MAX_SIZE = 100

class ConnectionManager:
    def __init__(self):
        self.active_connections: Set[WebSocket] = set()
        self.subscriptions: Dict[WebSocket, Set[str]] = {}
        self.subscriptions_by_task: Dict[str, Set[WebSocket]] = {}
        self.send_queues: Dict[WebSocket, asyncio.Queue[str | object]] = {}
        self.sender_tasks: Dict[WebSocket, asyncio.Task] = {}
        self._lock = asyncio.Lock()

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        queue: asyncio.Queue[str | object] = asyncio.Queue(maxsize=QUEUE_MAX_SIZE)
        sender_task = asyncio.create_task(self._sender_loop(websocket, queue))
        async with self._lock:
            self.active_connections.add(websocket)
            self.subscriptions[websocket] = set()
            self.send_queues[websocket] = queue
            self.sender_tasks[websocket] = sender_task

    async def disconnect(self, websocket: WebSocket):
        async with self._lock:
            self.active_connections.discard(websocket)
            task_ids = self.subscriptions.pop(websocket, set())
            for task_id in task_ids:
                subscribers = self.subscriptions_by_task.get(task_id)
                if subscribers is None:
                    continue
                subscribers.discard(websocket)
                if not subscribers:
                    self.subscriptions_by_task.pop(task_id, None)
            queue = self.send_queues.pop(websocket, None)
            sender_task = self.sender_tasks.pop(websocket, None)

        if queue is not None and sender_task is not asyncio.current_task():
            await self._enqueue(queue, QUEUE_STOP)

        if sender_task is not None and sender_task is not asyncio.current_task():
            try:
                await sender_task
            except asyncio.CancelledError:
                pass
            except Exception:
                pass

    async def subscribe(self, websocket: WebSocket, guids: Set[str]):
        async with self._lock:
            old_guids = self.subscriptions.get(websocket, set())
            for task_id in old_guids - guids:
                subscribers = self.subscriptions_by_task.get(task_id)
                if subscribers is None:
                    continue
                subscribers.discard(websocket)
                if not subscribers:
                    self.subscriptions_by_task.pop(task_id, None)

            for task_id in guids:
                self.subscriptions_by_task.setdefault(task_id, set()).add(websocket)

            self.subscriptions[websocket] = guids

    async def broadcast(self, task_id: str, message: str):
        async with self._lock:
            queues = [
                self.send_queues[ws]
                for ws in self.subscriptions_by_task.get(task_id, ())
                if ws in self.send_queues
            ]

        await asyncio.gather(
            *(self._enqueue(queue, message) for queue in queues),
            return_exceptions=True,
        )

    async def send_json(self, websocket: WebSocket, message: dict):
        await self.send_text(websocket, json.dumps(message))

    async def send_text(self, websocket: WebSocket, message: str):
        async with self._lock:
            queue = self.send_queues.get(websocket)
        if queue is None:
            return
        await self._enqueue(queue, message)

    async def _sender_loop(self, websocket: WebSocket, queue: asyncio.Queue[str | object]):
        try:
            while True:
                message = await queue.get()
                if message is QUEUE_STOP:
                    return
                await websocket.send_text(str(message))
        except Exception:
            await self.disconnect(websocket)

    @staticmethod
    async def _enqueue(queue: asyncio.Queue[str | object], message: str | object):
        await queue.put(message)
