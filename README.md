# TickFlow OHLC Streaming

This repo provides two services for publishing finalized 1-minute OHLC candles and streaming them to many WebSocket clients.

## Services

### 1) `market_ingest` (producer)

- Computes OHLC candles in-memory per token.
- Finalizes candles on minute rollover.
- Persists history to Redis (hash per token/day).
- Publishes finalized candles via Redis Pub/Sub.
- Optionally writes live forming candles (throttled).

### 2) `ws_gateway` (consumer)

- FastAPI WebSocket server that supports many clients.
- On connect, backfills history from market open to now.
- Subscribes to Redis pub/sub for live finalized candles (and optional forming candles).

## Redis Schema

- History: `ohlc:1m:{token}:{YYYYMMDD}` (HASH)
  - field: `minute` (e.g., 900, 901)
  - value: msgpack-encoded candle
  - TTL: 2 days
- Latest snapshot: `ohlc:latest:{token}` (STRING)
- Live forming: `ohlc:live:{token}` (STRING)
- Pub/Sub channels:
  - Final: `pub:ohlc:1m:final`
  - Live: `pub:ohlc:live`

## Candle Encoding

`msgspec` + `msgpack` with fields:

```json
{
  "token": 260105,
  "minute": 915,
  "o": 123.45,
  "h": 125.0,
  "l": 122.8,
  "c": 124.1,
  "v": 123456,
  "ts_ms": 1711865700000
}
```

## Run

### 1) Start Redis

```bash
redis-server
```

### 2) Start market ingest

```bash
python -m market_ingest.ingest_service
```

Replace the `demo_tick_loop` in `market_ingest/ingest_service.py` with your live NSE feed integration.

### 3) Start WebSocket gateway

```bash
uvicorn services.ws_gateway.app:app --host 0.0.0.0 --port 8000
```

## WebSocket Protocol

On connect, the client sends a JSON payload:

```json
{
  "tokens": [260105, 260109],
  "from": "09:00",
  "mode": "1m",
  "want_live": true,
  "want_forming": false
}
```

Server responses:

- Backfill chunks:

```json
{
  "type": "backfill",
  "token": 260105,
  "candles": [[915, 100.0, 101.0, 99.5, 100.5, 1234]]
}
```

- Live finalized candle:

```json
{
  "type": "final",
  "token": 260105,
  "candle": [916, 100.5, 101.2, 100.1, 101.0, 2345]
}
```

- Live forming candle (optional):

```json
{
  "type": "forming",
  "token": 260105,
  "candle": [917, 101.0, 101.4, 100.8, 101.2, 555]
}
```

## Test Client

Run a simple client to validate backfill + live streaming:

```bash
python scripts/ws_test_client.py --tokens 260105 260109
```
