from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv


BASE_DIR = Path(__file__).resolve().parents[1]
ENV_PATH = BASE_DIR / ".env"

load_dotenv(dotenv_path=ENV_PATH if ENV_PATH.exists() else None, override=True)


REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD", "")
REDIS_PREFIX = os.getenv("CRYPTO_INFRA_PREFIX", "crypto_infra")

DELTA_API_KEY = os.getenv("DELTA_API_KEY", "")
DELTA_SECRET = os.getenv("DELTA_SECRET", "")
DELTA_BASE_URL = os.getenv("DELTA_BASE_URL", "https://api.india.delta.exchange")

FIREBASE_STRATEGY_VAULT = os.getenv("FIREBASE_STRATEGYVAULT", "")
FIREBASE_STOCKPRICES = os.getenv("FIREBASE_STOCKPRICES", "")

MARKET_DATA_LOOP_SECONDS = float(os.getenv("MARKET_DATA_LOOP_SECONDS", "1"))
SUBSCRIPTION_REFRESH_SECONDS = float(os.getenv("MARKET_SUBSCRIPTION_REFRESH_SECONDS", "2"))
CANDLE_SNAPSHOT_LIMIT = int(os.getenv("MARKET_CANDLE_SNAPSHOT_LIMIT", "500"))
