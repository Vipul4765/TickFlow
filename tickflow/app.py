from __future__ import annotations

import asyncio
import json
from typing import Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
import contextlib

from tickflow.config import settings
from tickflow.connection_manager import ClientConnection, ConnectionManager
from tickflow.redis_client import create_redis_client


app = FastAPI()
manager = ConnectionManager()
redis = create_redis_client()


async def parse_payload(raw: Any) -> dict[str, Any] | None:
    if raw is None:
        return None
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8")
    if isinstance(raw, str):
        raw = raw.strip()
        if not raw:
            return None
        return json.loads(raw)
    if isinstance(raw, dict):
        return raw
    return None


async def pubsub_listener() -> None:
    pubsub = redis.pubsub()
    await pubsub.subscribe(settings.pubsub_channel)
    async for message in pubsub.listen():
        if message.get("type") != "message":
            continue
        payload = await parse_payload(message.get("data"))
        if not payload:
            continue
        token = payload.get("token")
        if token is None:
            continue
        live_message = {
            "type": "live",
            "token": token,
            "minute": payload.get("minute"),
            "open": payload.get("open"),
            "high": payload.get("high"),
            "low": payload.get("low"),
            "close": payload.get("close"),
            "volume": payload.get("volume"),
            "timestamp_ms": payload.get("timestamp_ms"),
        }
        await manager.broadcast_live(int(token), live_message)


async def backfill_token(
    connection: ClientConnection, token: int, date: str, from_minute: int
) -> None:
    key = settings.history_key_template.format(date=date, token=token)
    fields = await redis.hkeys(key)
    parsed_fields: list[int] = []
    for field in fields:
        if isinstance(field, (bytes, bytearray)):
            field_value = field.decode("utf-8")
        else:
            field_value = str(field)
        try:
            minute_value = int(field_value)
        except ValueError:
            continue
        if minute_value >= from_minute:
            parsed_fields.append(minute_value)
    parsed_fields.sort()
    chunk_size = settings.backfill_chunk_size
    for idx in range(0, len(parsed_fields), chunk_size):
        chunk = parsed_fields[idx : idx + chunk_size]
        if not chunk:
            continue
        chunk_fields = [str(minute) for minute in chunk]
        values = await redis.hmget(key, chunk_fields)
        candles: list[list[Any]] = []
        for value in values:
            payload = await parse_payload(value)
            if payload is None:
                continue
            if isinstance(payload, list):
                candles.append(payload)
            elif isinstance(payload, dict):
                candles.append(
                    [
                        payload.get("minute"),
                        payload.get("open"),
                        payload.get("high"),
                        payload.get("low"),
                        payload.get("close"),
                        payload.get("volume"),
                        payload.get("timestamp_ms"),
                    ]
                )
        if candles:
            message = {"type": "backfill", "token": token, "candles": candles}
            if not connection.enqueue(message):
                await connection.close()
                await manager.unregister(connection)
                return


@app.on_event("startup")
async def on_startup() -> None:
    app.state.pubsub_task = asyncio.create_task(pubsub_listener())


@app.on_event("shutdown")
async def on_shutdown() -> None:
    pubsub_task = getattr(app.state, "pubsub_task", None)
    if pubsub_task:
        pubsub_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await pubsub_task
    await manager.close_all()
    await redis.close()


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket) -> None:
    await websocket.accept()
    connection = ClientConnection(websocket=websocket)
    await connection.start()
    try:
        init_payload = await websocket.receive_json()
        tokens = [int(token) for token in init_payload.get("tokens", [])]
        date = init_payload.get("date")
        from_minute = int(init_payload.get("from_minute", 0))
        if not tokens or not date:
            await websocket.close(code=1008)
            return
        await manager.register(connection, tokens)
        for token in tokens:
            await backfill_token(connection, token, date, from_minute)
        connection.live_ready.set()
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        await manager.unregister(connection)
        await connection.close()
