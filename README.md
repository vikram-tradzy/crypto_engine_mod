# Crypto Infra

This folder introduces a multiprocess runtime around the existing strategy folders without moving or renaming the strategy code.

## Services

- `market_data_service.py`
  - Owns the Delta websocket.
  - Reads subscription requests from Redis.
  - Publishes LTP and candle snapshots to Redis.

- `run_btc_short_strangle.py`
  - Runs `strategies/BTC_ShortStrangle/strategy_async.py` in its own process.
  - Reads market data through Redis-backed helper functions.

- `run_btc_option_trend.py`
  - Runs `strategies/BTC_OPTION_TREND/btc_opt_trend_async.py` in its own process.
  - Reads market data through Redis-backed helper functions.

- `execution_service.py`
  - Added as the dedicated process slot for order routing.
  - In this first pass it only publishes a heartbeat. Existing strategies still execute orders directly.

## Redis keys

- `crypto_infra:subscriptions`
  - Redis hash of symbol -> subscription config JSON.
- `crypto_infra:ltp:<symbol>`
  - Latest market-data snapshot.
- `crypto_infra:candles:<symbol>`
  - Latest candle snapshot in JSON format.
- `crypto_infra:heartbeat:<service>`
  - Health check payload for each long-running service.

## What changed in this phase

- Market data is now separable from strategy processes.
- Each strategy can run in a dedicated Supervisor program.
- Existing strategy folders and codepaths remain intact.

## Next phase

To fully centralize execution:

1. Add Redis order-request and order-response streams.
2. Route strategy `run_multi_account_entry/exit` helpers through the execution service.
3. Keep broker fanout, retries, idempotency, and order-state reconciliation in one process.
