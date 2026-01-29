from __future__ import annotations

import argparse
import asyncio
import json

import websockets


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="ws://localhost:8000/ws")
    parser.add_argument("--tokens", nargs="+", type=int, required=True)
    parser.add_argument("--from-time", default="09:00")
    parser.add_argument("--want-forming", action="store_true")
    return parser.parse_args()


async def main() -> None:
    args = parse_args()
    async with websockets.connect(args.url) as websocket:
        await websocket.send(
            json.dumps(
                {
                    "tokens": args.tokens,
                    "from": args.from_time,
                    "mode": "1m",
                    "want_live": True,
                    "want_forming": args.want_forming,
                }
            )
        )
        backfill_counts = {token: 0 for token in args.tokens}
        async for message in websocket:
            payload = json.loads(message)
            if payload.get("type") == "backfill":
                backfill_counts[payload["token"]] += len(payload.get("candles", []))
                print("Backfill", payload["token"], backfill_counts[payload["token"]])
            else:
                print("Live", payload)


if __name__ == "__main__":
    asyncio.run(main())
