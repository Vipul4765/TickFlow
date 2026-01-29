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
class IngestConfig:
    market_open: time = time(9, 0)
    history_ttl_seconds: int = 60 * 60 * 24 * 2
    channel_final: str = "pub:ohlc:1m:final"
    channel_live: str = "pub:ohlc:live"
    history_key_prefix: str = "ohlc:1m"
    latest_key_prefix: str = "ohlc:latest"
    live_key_prefix: str = "ohlc:live"
    live_throttle_ms: int = 350
    write_latest: bool = True
    write_live: bool = True
