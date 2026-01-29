from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Iterable

from zoneinfo import ZoneInfo

from market_ingest.encoding import Candle


IST = ZoneInfo("Asia/Kolkata")


@dataclass
class Tick:
    token: int
    price: float
    volume: int
    ts_ms: int


@dataclass
class OhlcState:
    token: int
    minute: int
    o: float
    h: float
    l: float
    c: float
    v: int
    ts_ms: int


class OhlcEngine:
    def __init__(self) -> None:
        self._state: dict[int, OhlcState] = {}

    def update(self, tick: Tick) -> tuple[Candle | None, Candle]:
        minute = minute_int_from_ts(tick.ts_ms)
        state = self._state.get(tick.token)
        if state is None:
            state = OhlcState(
                token=tick.token,
                minute=minute,
                o=tick.price,
                h=tick.price,
                l=tick.price,
                c=tick.price,
                v=tick.volume,
                ts_ms=tick.ts_ms,
            )
            self._state[tick.token] = state
            return None, state_to_candle(state)

        if minute != state.minute:
            finalized = state_to_candle(state)
            state.minute = minute
            state.o = tick.price
            state.h = tick.price
            state.l = tick.price
            state.c = tick.price
            state.v = tick.volume
            state.ts_ms = tick.ts_ms
            return finalized, state_to_candle(state)

        state.h = max(state.h, tick.price)
        state.l = min(state.l, tick.price)
        state.c = tick.price
        state.v += tick.volume
        state.ts_ms = tick.ts_ms
        return None, state_to_candle(state)

    def snapshot(self) -> Iterable[Candle]:
        return [state_to_candle(state) for state in self._state.values()]


def minute_int_from_ts(ts_ms: int) -> int:
    dt = datetime.fromtimestamp(ts_ms / 1000, tz=IST)
    return dt.hour * 100 + dt.minute


def date_str_from_ts(ts_ms: int) -> str:
    dt = datetime.fromtimestamp(ts_ms / 1000, tz=IST)
    return dt.strftime("%Y%m%d")


def state_to_candle(state: OhlcState) -> Candle:
    return Candle(
        token=state.token,
        minute=state.minute,
        o=state.o,
        h=state.h,
        l=state.l,
        c=state.c,
        v=state.v,
        ts_ms=state.ts_ms,
    )
