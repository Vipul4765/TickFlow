from __future__ import annotations

import msgspec


class Candle(msgspec.Struct, frozen=True):
    token: int
    minute: int
    o: float
    h: float
    l: float
    c: float
    v: int
    ts_ms: int | None = None


_encoder = msgspec.msgpack.Encoder()
_decoder = msgspec.msgpack.Decoder(Candle)


def encode_candle(candle: Candle) -> bytes:
    return _encoder.encode(candle)


def decode_candle(payload: bytes) -> Candle:
    return _decoder.decode(payload)


def candle_to_list(candle: Candle) -> list[float | int]:
    return [
        candle.minute,
        candle.o,
        candle.h,
        candle.l,
        candle.c,
        candle.v,
    ]
