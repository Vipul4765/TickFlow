from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime
from typing import Iterable

from redis.asyncio import Redis
from zoneinfo import ZoneInfo

from market_ingest.config import IngestConfig
from market_ingest.encoding import Candle, encode_candle

IST = ZoneInfo("Asia/Kolkata")


@dataclass
class WriterStats:
    final_written: int = 0
    live_written: int = 0


class CandleRedisWriter:
    def __init__(self, redis: Redis, config: IngestConfig) -> None:
        self._redis = redis
        self._config = config
        self._last_live_write_ms: dict[int, int] = {}
        self._stats = WriterStats()

    @property
    def stats(self) -> WriterStats:
        return self._stats

    async def write_final(self, candle: Candle) -> None:
        date_str = date_str_from_minute(candle.ts_ms)
        history_key = f"{self._config.history_key_prefix}:{candle.token}:{date_str}"
        payload = encode_candle(candle)
        await self._redis.hset(history_key, candle.minute, payload)
        await self._redis.expire(history_key, self._config.history_ttl_seconds)
        await self._redis.publish(self._config.channel_final, payload)
        if self._config.write_latest:
            latest_key = f"{self._config.latest_key_prefix}:{candle.token}"
            await self._redis.set(latest_key, payload, ex=self._config.history_ttl_seconds)
        self._stats.final_written += 1

    async def write_live(self, candle: Candle) -> None:
        if not self._config.write_live:
            return
        last = self._last_live_write_ms.get(candle.token)
        if last is not None and candle.ts_ms - last < self._config.live_throttle_ms:
            return
        self._last_live_write_ms[candle.token] = candle.ts_ms
        payload = encode_candle(candle)
        live_key = f"{self._config.live_key_prefix}:{candle.token}"
        await self._redis.set(live_key, payload, ex=self._config.history_ttl_seconds)
        await self._redis.publish(self._config.channel_live, payload)
        self._stats.live_written += 1

    async def write_batch_final(self, candles: Iterable[Candle]) -> None:
        for candle in candles:
            await self.write_final(candle)

    async def close(self) -> None:
        await self._redis.close()
        await asyncio.sleep(0)


def date_str_from_minute(ts_ms: int) -> str:
    dt = datetime.fromtimestamp(ts_ms / 1000, tz=IST)
    return dt.strftime("%Y%m%d")
