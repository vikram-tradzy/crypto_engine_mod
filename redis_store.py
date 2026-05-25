from __future__ import annotations

import json
from typing import Any

import pandas as pd
import redis

try:
    from .config import (
        CANDLE_SNAPSHOT_LIMIT,
        REDIS_DB,
        REDIS_HOST,
        REDIS_PASSWORD,
        REDIS_PORT,
        REDIS_PREFIX,
    )
except ImportError:
    from config import (  # type: ignore
        CANDLE_SNAPSHOT_LIMIT,
        REDIS_DB,
        REDIS_HOST,
        REDIS_PASSWORD,
        REDIS_PORT,
        REDIS_PREFIX,
    )


def get_redis_client() -> redis.Redis:
    return redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        db=REDIS_DB,
        password=REDIS_PASSWORD or None,
        decode_responses=True,
        socket_timeout=5,
        socket_connect_timeout=5,
    )


def redis_key(*parts: str) -> str:
    suffix = ":".join(str(part) for part in parts if part is not None and str(part) != "")
    return f"{REDIS_PREFIX}:{suffix}" if suffix else REDIS_PREFIX


def register_subscription(
    client: redis.Redis,
    symbol: str,
    timeframe: int = 1,
    historical: bool = False,
    spot: bool = False,
) -> None:
    config = {
        "symbol": symbol,
        "timeframe": int(timeframe),
        "historical": bool(historical),
        "spot": bool(spot),
    }
    client.hset(redis_key("subscriptions"), symbol, json.dumps(config))


def get_all_subscriptions(client: redis.Redis) -> dict[str, dict[str, Any]]:
    raw = client.hgetall(redis_key("subscriptions"))
    result: dict[str, dict[str, Any]] = {}
    for symbol, payload in raw.items():
        try:
            result[symbol] = json.loads(payload)
        except json.JSONDecodeError:
            continue
    return result


def store_ltp(client: redis.Redis, symbol: str, payload: dict[str, Any]) -> None:
    client.set(redis_key("ltp", symbol), json.dumps(payload))


def get_ltp(client: redis.Redis, symbol: str) -> dict[str, Any] | None:
    raw = client.get(redis_key("ltp", symbol))
    if not raw:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return None


def store_candles(client: redis.Redis, symbol: str, df: pd.DataFrame | None) -> None:
    if df is None or df.empty:
        return
    frame = df.tail(CANDLE_SNAPSHOT_LIMIT).copy()
    if "datetime" in frame.columns:
        frame["datetime"] = frame["datetime"].astype(str)
    client.set(redis_key("candles", symbol), frame.to_json(orient="records"))


def get_candles(client: redis.Redis, symbol: str) -> pd.DataFrame | None:
    raw = client.get(redis_key("candles", symbol))
    if not raw:
        return None
    try:
        records = json.loads(raw)
    except json.JSONDecodeError:
        return None
    if not records:
        return pd.DataFrame()
    frame = pd.DataFrame(records)
    if "datetime" in frame.columns:
        frame["datetime"] = pd.to_datetime(frame["datetime"], errors="coerce")
    return frame


def set_heartbeat(client: redis.Redis, service_name: str, payload: dict[str, Any]) -> None:
    client.set(redis_key("heartbeat", service_name), json.dumps(payload))
