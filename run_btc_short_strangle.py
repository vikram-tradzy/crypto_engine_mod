from strategies.BTC_ShortStrangle.strategy_async import run_strategy

try:
    from .strategy_service import run_strategy_process
except ImportError:
    from strategy_service import run_strategy_process  # type: ignore


if __name__ == "__main__":
    run_strategy_process("BTC_ShortStrangle", run_strategy)
