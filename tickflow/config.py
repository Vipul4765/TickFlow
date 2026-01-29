from __future__ import annotations

import os


class Settings:
    def __init__(self) -> None:
        self.redis_url = os.getenv("REDIS_URL", "redis://localhost:6379/0")
        self.pubsub_channel = os.getenv("PUBSUB_CHANNEL", "pub:ohlc:1m:final")
        self.history_key_template = os.getenv(
            "HISTORY_KEY_TEMPLATE", "ohlc:1m:{date}:{token}"
        )
        self.backfill_chunk_size = int(os.getenv("BACKFILL_CHUNK_SIZE", "300"))
        self.queue_maxsize = int(os.getenv("QUEUE_MAXSIZE", "1000"))


settings = Settings()
