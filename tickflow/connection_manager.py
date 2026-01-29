from __future__ import annotations

import asyncio
import contextlib
import json
from dataclasses import dataclass, field
from typing import Any, Iterable

from fastapi import WebSocket

from tickflow.config import settings


@dataclass(eq=False)
class ClientConnection:
    websocket: WebSocket
    queue: asyncio.Queue[dict[str, Any]] = field(
        default_factory=lambda: asyncio.Queue(maxsize=settings.queue_maxsize)
    )
    tokens: set[int] = field(default_factory=set)
    live_ready: asyncio.Event = field(default_factory=asyncio.Event)
    sender_task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        self.sender_task = asyncio.create_task(self._sender())

    async def close(self) -> None:
        if self.sender_task:
            self.sender_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.sender_task
        with contextlib.suppress(RuntimeError, asyncio.CancelledError):
            await self.websocket.close()

    def enqueue(self, message: dict[str, Any]) -> bool:
        try:
            self.queue.put_nowait(message)
            return True
        except asyncio.QueueFull:
            return False

    async def _sender(self) -> None:
        while True:
            message = await self.queue.get()
            await self.websocket.send_text(json.dumps(message))


class ConnectionManager:
    def __init__(self) -> None:
        self._token_to_connections: dict[int, set[ClientConnection]] = {}
        self._connection_to_tokens: dict[ClientConnection, set[int]] = {}
        self._lock = asyncio.Lock()

    async def register(self, connection: ClientConnection, tokens: Iterable[int]) -> None:
        async with self._lock:
            token_set = self._connection_to_tokens.setdefault(connection, set())
            for token in tokens:
                token_set.add(token)
                self._token_to_connections.setdefault(token, set()).add(connection)
            connection.tokens = set(token_set)

    async def unregister(self, connection: ClientConnection) -> None:
        async with self._lock:
            tokens = self._connection_to_tokens.pop(connection, set())
            for token in tokens:
                connections = self._token_to_connections.get(token)
                if connections:
                    connections.discard(connection)
                    if not connections:
                        self._token_to_connections.pop(token, None)

    async def broadcast_live(self, token: int, message: dict[str, Any]) -> None:
        async with self._lock:
            connections = list(self._token_to_connections.get(token, set()))
        for connection in connections:
            if not connection.live_ready.is_set():
                continue
            if not connection.enqueue(message):
                await connection.close()
                await self.unregister(connection)

    async def close_all(self) -> None:
        async with self._lock:
            connections = list(self._connection_to_tokens.keys())
        for connection in connections:
            await connection.close()
            await self.unregister(connection)
