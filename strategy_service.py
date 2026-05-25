from __future__ import annotations

import logging
from typing import Callable

try:
    from .firebase_context import get_backtest_db, get_vault_db
    from .live_users import create_live_user_dict_optimized
    from .market_data_client import build_market_data_functions
except ImportError:
    from firebase_context import get_backtest_db, get_vault_db  # type: ignore
    from live_users import create_live_user_dict_optimized  # type: ignore
    from market_data_client import build_market_data_functions  # type: ignore


def setup_logger(service_name: str) -> logging.Logger:
    logger = logging.getLogger(service_name)
    logger.setLevel(logging.INFO)
    if logger.handlers:
        return logger
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s - %(levelname)s - %(message)s"))
    logger.addHandler(handler)
    return logger


def run_strategy_process(strategy_name: str, strategy_runner: Callable) -> None:
    logger = setup_logger(f"crypto_infra.{strategy_name}")
    subscribe, get_ltp, get_candles = build_market_data_functions()
    vault_db = get_vault_db()
    backtest_db = get_backtest_db()
    live_users = create_live_user_dict_optimized(backtest_db, strategy_name)

    logger.info("Starting strategy process for %s with %s live users", strategy_name, len(live_users))
    strategy_runner(live_users, subscribe, get_ltp, get_candles, vault_db, backtest_db)
