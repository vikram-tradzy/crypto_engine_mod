from strategies.BTC_OPTION_TREND.btc_opt_trend_async import run_strategy

try:
    from .strategy_service import run_strategy_process
except ImportError:
    from strategy_service import run_strategy_process  # type: ignore


if __name__ == "__main__":
    run_strategy_process("BTC_OPTION_TREND", run_strategy)
