from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Iterable

from redis.asyncio import Redis

from market_ingest.config import IngestConfig, RedisConfig
from market_ingest.ohlc import OhlcEngine, Tick
from market_ingest.redis_writer import CandleRedisWriter

logger = logging.getLogger(__name__)


@dataclass
class IngestDependencies:
    redis: Redis
    writer: CandleRedisWriter
    engine: OhlcEngine


def build_dependencies(
    redis_config: RedisConfig | None = None,
    ingest_config: IngestConfig | None = None,
) -> IngestDependencies:
    redis_config = redis_config or RedisConfig()
    ingest_config = ingest_config or IngestConfig()
    redis = Redis(
        host=redis_config.host,
        port=redis_config.port,
        db=redis_config.db,
        password=redis_config.password,
        decode_responses=False,
    )
    writer = CandleRedisWriter(redis, ingest_config)
    engine = OhlcEngine()
    return IngestDependencies(redis=redis, writer=writer, engine=engine)


class MarketIngestor:
    def __init__(self, deps: IngestDependencies) -> None:
        self._deps = deps
        self._lock = asyncio.Lock()

    async def on_ticks(self, ticks: Iterable[Tick]) -> None:
        async with self._lock:
            for tick in ticks:
                finalized, forming = self._deps.engine.update(tick)
                if finalized is not None:
                    await self._deps.writer.write_final(finalized)
                await self._deps.writer.write_live(forming)

    async def close(self) -> None:
        await self._deps.writer.close()


async def demo_tick_loop() -> None:
    """Example placeholder loop. Replace with real NSE feed integration."""
    deps = build_dependencies()
    ingestor = MarketIngestor(deps)
    try:
        while True:
            await asyncio.sleep(1)
            logger.debug("Waiting for real ticks...")
    finally:
        await ingestor.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(demo_tick_loop())
