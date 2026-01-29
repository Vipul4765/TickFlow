from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, time, timedelta
from typing import Any, Iterable

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from redis.asyncio import Redis
from zoneinfo import ZoneInfo

from market_ingest.encoding import Candle, candle_to_list, decode_candle
from services.ws_gateway.config import GatewayConfig, RedisConfig

IST = ZoneInfo("Asia/Kolkata")

logger = logging.getLogger(__name__)

app = FastAPI()


@dataclass
class ConnectionState:
    conn_id: str
    websocket: WebSocket
    tokens: set[int]
    want_forming: bool
    send_queue: asyncio.Queue[str]
    last_sent: dict[int, int] = field(default_factory=dict)


class ConnectionManager:
    def __init__(self, config: GatewayConfig) -> None:
        self._config = config
        self._connections: dict[str, ConnectionState] = {}
        self._token_routes: dict[int, set[str]] = {}

    def add(self, state: ConnectionState) -> None:
        self._connections[state.conn_id] = state
        for token in state.tokens:
            self._token_routes.setdefault(token, set()).add(state.conn_id)

    def remove(self, conn_id: str) -> None:
        state = self._connections.pop(conn_id, None)
        if not state:
            return
        for token in state.tokens:
            routes = self._token_routes.get(token)
            if routes:
                routes.discard(conn_id)
                if not routes:
                    self._token_routes.pop(token, None)

    def subscribers_for(self, token: int) -> list[ConnectionState]:
        conn_ids = self._token_routes.get(token, set())
        return [self._connections[conn_id] for conn_id in conn_ids if conn_id in self._connections]

    async def queue_message(self, conn_id: str, message: dict[str, Any]) -> None:
        state = self._connections.get(conn_id)
        if not state:
            return
        payload = json.dumps(message, separators=(",", ":"))
        if state.send_queue.full():
            logger.warning("Send queue full for %s; disconnecting", conn_id)
            await state.websocket.close()
            self.remove(conn_id)
            return
        await state.send_queue.put(payload)

    async def broadcast_candle(self, candle: Candle, msg_type: str) -> None:
        for state in self.subscribers_for(candle.token):
            if msg_type == "forming" and not state.want_forming:
                continue
            last = state.last_sent.get(candle.token)
            if last is not None and candle.minute <= last:
                continue
            state.last_sent[candle.token] = candle.minute
            message = {
                "type": msg_type,
                "token": candle.token,
                "candle": candle_to_list(candle),
            }
            await self.queue_message(state.conn_id, message)


@dataclass
class BackfillRequest:
    tokens: list[int]
    from_time: str | None
    mode: str
    want_live: bool
    want_forming: bool


class RedisGateway:
    def __init__(self, redis: Redis, config: GatewayConfig) -> None:
        self._redis = redis
        self._config = config

    async def backfill(
        self,
        conn_id: str,
        manager: ConnectionManager,
        request: BackfillRequest,
    ) -> None:
        start_time = datetime.now(tz=IST)
        start_dt, end_dt = resolve_backfill_window(request.from_time, self._config.market_open)
        date_str = start_dt.strftime("%Y%m%d")
        minute_fields = list(iter_minutes(start_dt, end_dt))
        for chunk in chunk_list(minute_fields, self._config.backfill_chunk_size):
            pipeline = self._redis.pipeline()
            for token in request.tokens:
                key = f"{self._config.history_key_prefix}:{token}:{date_str}"
                pipeline.hmget(key, chunk)
            results = await pipeline.execute()
            for token, values in zip(request.tokens, results):
                candles = []
                for payload in values:
                    if payload is None:
                        continue
                    candle = decode_candle(payload)
                    candles.append(candle_to_list(candle))
                if candles:
                    await manager.queue_message(
                        conn_id,
                        {
                            "type": "backfill",
                            "token": token,
                            "candles": candles,
                        },
                    )
            await asyncio.sleep(0)
        elapsed = (datetime.now(tz=IST) - start_time).total_seconds()
        logger.info("Backfill complete for %s in %.2fs", conn_id, elapsed)


async def sender_loop(conn_id: str, state: ConnectionState, config: GatewayConfig) -> None:
    try:
        while True:
            payload = await state.send_queue.get()
            await asyncio.wait_for(state.websocket.send_text(payload), timeout=config.send_timeout_seconds)
    except (WebSocketDisconnect, asyncio.CancelledError):
        return
    except Exception:
        logger.exception("Sender loop failed for %s", conn_id)


async def pubsub_loop(redis: Redis, manager: ConnectionManager, config: GatewayConfig) -> None:
    backoff = 1.0
    while True:
        try:
            pubsub = redis.pubsub()
            await pubsub.subscribe(config.channel_final, config.channel_live)
            logger.info("Subscribed to pubsub channels")
            async for message in pubsub.listen():
                if message["type"] != "message":
                    continue
                channel = message["channel"].decode() if isinstance(message["channel"], bytes) else message["channel"]
                payload = message["data"]
                candle = decode_candle(payload)
                msg_type = "final" if channel == config.channel_final else "forming"
                await manager.broadcast_candle(candle, msg_type)
            backoff = 1.0
        except Exception:
            logger.exception("Pubsub loop error; reconnecting")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30.0)


@app.on_event("startup")
async def startup() -> None:
    logging.basicConfig(level=logging.INFO)
    redis_config = RedisConfig()
    config = GatewayConfig()
    app.state.config = config
    app.state.redis = Redis(
        host=redis_config.host,
        port=redis_config.port,
        db=redis_config.db,
        password=redis_config.password,
        decode_responses=False,
    )
    app.state.manager = ConnectionManager(config)
    app.state.gateway = RedisGateway(app.state.redis, config)
    app.state.pubsub_task = asyncio.create_task(pubsub_loop(app.state.redis, app.state.manager, config))


@app.on_event("shutdown")
async def shutdown() -> None:
    app.state.pubsub_task.cancel()
    await app.state.redis.close()


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket) -> None:
    await websocket.accept()
    conn_id = str(id(websocket))
    try:
        init_payload = await websocket.receive_text()
        request = parse_request(init_payload)
    except Exception as exc:
        await websocket.close(code=1003)
        logger.warning("Invalid init payload: %s", exc)
        return

    manager: ConnectionManager = app.state.manager
    tokens = set(request.tokens) if request.want_live else set()
    state = ConnectionState(
        conn_id=conn_id,
        websocket=websocket,
        tokens=tokens,
        want_forming=request.want_forming,
        send_queue=asyncio.Queue(maxsize=app.state.config.max_queue_size),
    )
    manager.add(state)
    sender_task = asyncio.create_task(sender_loop(conn_id, state, app.state.config))
    logger.info("Client connected %s tokens=%s", conn_id, request.tokens)

    backfill_task = asyncio.create_task(app.state.gateway.backfill(conn_id, manager, request))

    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        logger.info("Client disconnected %s", conn_id)
    finally:
        manager.remove(conn_id)
        sender_task.cancel()
        backfill_task.cancel()


def parse_request(payload: str) -> BackfillRequest:
    data = json.loads(payload)
    tokens = [int(token) for token in data.get("tokens", [])]
    if not tokens:
        raise ValueError("tokens is required")
    return BackfillRequest(
        tokens=tokens,
        from_time=data.get("from"),
        mode=data.get("mode", "1m"),
        want_live=bool(data.get("want_live", True)),
        want_forming=bool(data.get("want_forming", False)),
    )


def resolve_backfill_window(from_time: str | None, market_open: time) -> tuple[datetime, datetime]:
    now = datetime.now(tz=IST)
    start_time = market_open
    if from_time:
        start_time = parse_time(from_time)
    start_dt = now.replace(hour=start_time.hour, minute=start_time.minute, second=0, microsecond=0)
    end_dt = now.replace(second=0, microsecond=0)
    if end_dt < start_dt:
        start_dt = start_dt - timedelta(days=1)
    return start_dt, end_dt


def iter_minutes(start: datetime, end: datetime) -> Iterable[int]:
    current = start
    while current <= end:
        yield current.hour * 100 + current.minute
        current += timedelta(minutes=1)


def parse_time(value: str) -> time:
    hour, minute = value.split(":")
    return time(hour=int(hour), minute=int(minute))


def chunk_list(values: list[int], size: int) -> Iterable[list[int]]:
    for i in range(0, len(values), size):
        yield values[i : i + size]
