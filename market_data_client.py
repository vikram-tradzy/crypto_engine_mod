from __future__ import annotations

from typing import Callable

from delta_ws import get_history

try:
    from .redis_store import get_candles, get_ltp, get_redis_client, register_subscription
except ImportError:
    from redis_store import get_candles, get_ltp, get_redis_client, register_subscription  # type: ignore


def build_market_data_functions() -> tuple[Callable, Callable, Callable]:
    redis_client = get_redis_client()

    def subscribe(symbol: str, timeframe: int = 1, historical: bool = False, spot: bool = False):
        register_subscription(redis_client, symbol, timeframe=timeframe, historical=historical, spot=spot)

    def ltp(symbol: str):
        return get_ltp(redis_client, symbol)

    def candles(symbol: str):
        frame = get_candles(redis_client, symbol)
        if frame is not None:
            return frame
        return get_history(symbol, 1)

    return subscribe, ltp, candles
