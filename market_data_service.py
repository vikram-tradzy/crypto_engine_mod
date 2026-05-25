from __future__ import annotations

import json
import logging
import time
from datetime import datetime
from zoneinfo import ZoneInfo

from delta_rest_client import DeltaRestClient
from delta_ws import candle_store, connect_ws, get_candles, ltp_store, set_delta_rest, subscribe_data

try:
    from .config import DELTA_API_KEY, DELTA_BASE_URL, DELTA_SECRET, MARKET_DATA_LOOP_SECONDS
    from .redis_store import (
        get_all_subscriptions,
        get_redis_client,
        set_heartbeat,
        store_candles,
        store_ltp,
    )
except ImportError:
    from config import DELTA_API_KEY, DELTA_BASE_URL, DELTA_SECRET, MARKET_DATA_LOOP_SECONDS  # type: ignore
    from redis_store import (  # type: ignore
        get_all_subscriptions,
        get_redis_client,
        set_heartbeat,
        store_candles,
        store_ltp,
    )


IST = ZoneInfo("Asia/Kolkata")


def setup_logger() -> logging.Logger:
    logger = logging.getLogger("crypto_infra.market_data")
    logger.setLevel(logging.INFO)
    if logger.handlers:
        return logger
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s - %(levelname)s - %(message)s"))
    logger.addHandler(handler)
    return logger


def sync_subscriptions(logger: logging.Logger, redis_client) -> None:
    for symbol, config in get_all_subscriptions(redis_client).items():
        try:
            subscribe_data(
                symbol,
                timeframe=int(config.get("timeframe", 1)),
                historical=bool(config.get("historical", False)),
                spot=bool(config.get("spot", False)),
            )
        except Exception as exc:
            logger.warning("Subscription sync failed for %s: %s", symbol, exc)


def publish_market_state(logger: logging.Logger, redis_client) -> None:
    for symbol, payload in list(ltp_store.items()):
        message = dict(payload)
        message["symbol"] = symbol
        message["updated_at"] = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S")
        store_ltp(redis_client, symbol, message)

    for symbol, frame in list(candle_store.items()):
        try:
            store_candles(redis_client, symbol, frame)
        except Exception as exc:
            logger.warning("Failed to publish candles for %s: %s", symbol, exc)


def main() -> None:
    logger = setup_logger()
    redis_client = get_redis_client()
    delta_client = DeltaRestClient(
        base_url=DELTA_BASE_URL,
        api_key=DELTA_API_KEY,
        api_secret=DELTA_SECRET,
    )

    set_delta_rest(delta_client)
    connect_ws()
    logger.info("Market data service started")

    while True:
        sync_subscriptions(logger, redis_client)
        publish_market_state(logger, redis_client)
        set_heartbeat(
            redis_client,
            "market_data",
            {
                "service": "market_data",
                "updated_at": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S"),
                "subscriptions": len(get_all_subscriptions(redis_client)),
                "ltp_symbols": len(ltp_store),
                "candle_symbols": len(candle_store),
            },
        )
        time.sleep(MARKET_DATA_LOOP_SECONDS)


if __name__ == "__main__":
    main()
