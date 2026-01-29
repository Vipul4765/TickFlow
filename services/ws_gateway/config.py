from __future__ import annotations

from dataclasses import dataclass
from datetime import time


@dataclass(frozen=True)
class RedisConfig:
    host: str = "localhost"
    port: int = 6379
    db: int = 0
    password: str | None = None


@dataclass(frozen=True)
class GatewayConfig:
    market_open: time = time(9, 0)
    history_ttl_seconds: int = 60 * 60 * 24 * 2
    history_key_prefix: str = "ohlc:1m"
    channel_final: str = "pub:ohlc:1m:final"
    channel_live: str = "pub:ohlc:live"
    backfill_chunk_size: int = 300
    max_queue_size: int = 500
    send_timeout_seconds: float = 10.0
    default_want_forming: bool = False
