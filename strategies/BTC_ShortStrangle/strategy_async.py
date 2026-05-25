import json
import logging
import os
import socket
import time as tm
import asyncio
import threading
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
import hashlib
import hmac
import aiohttp
import pandas as pd
import requests
from dotenv import load_dotenv
from firebase_admin import credentials, firestore
import firebase_admin
from cryptography.hazmat.primitives.ciphers.aead import AESGCM


BACKTEST_DB_CLIENT = None
BACKTEST_DB_LOCK = threading.Lock()


def save_today_trade(vault_db, strategy_id, trade_data):
    today = datetime.now(IST).strftime("%Y-%m-%d")

    try:
        strategy_ref = vault_db.collection("live-trades").document(strategy_id)

        trade_ref = strategy_ref.collection(today)

        trade_ref.add(trade_data)
        logger.info("Trade saved successfully for %s: %s", strategy_id, trade_data.get("symbol"))
        return True

    except Exception as e:
        logger.warning("Could not save trade to db for %s. %s", strategy_id, e)
        return False


def setup_logger(strategy_name: str, log_dir_name: str) -> logging.Logger:
    log_dir = BASE_DIR / log_dir_name
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"{strategy_name}_{datetime.now(IST).strftime('%Y%m%d')}.log"

    strategy_logger = logging.getLogger(strategy_name)
    strategy_logger.setLevel(logging.INFO)
    strategy_logger.propagate = False

    if strategy_logger.handlers:
        return strategy_logger

    formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")

    file_handler = logging.FileHandler(log_file)
    file_handler.setFormatter(formatter)
    strategy_logger.addHandler(file_handler)

    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)
    strategy_logger.addHandler(stream_handler)
    return strategy_logger


class AsyncMultiAccountTrader:
    def __init__(self, account, strategy_logger, pre_order_hook=None):
        self.name = account["name"]
        self.api_key = account["api_key"]
        self.api_secret = account["api_secret"]
        self.multiplier = int(account.get("multiplier", 1))
        self.logger = strategy_logger
        self.pre_order_hook = pre_order_hook

    def _generate_signature(self, method, timestamp, path, query_string, payload):
        signature_data = method + timestamp + path + query_string + payload
        return hmac.new(
            bytes(self.api_secret, "utf-8"),
            bytes(signature_data, "utf-8"),
            hashlib.sha256,
        ).hexdigest()

    async def _request(self, session, method, path, payload=None):
        timestamp = str(int(tm.time()))
        body = json.dumps(payload) if payload else ""
        signature = self._generate_signature(method, timestamp, path, "", body)

        headers = {
            "api-key": self.api_key,
            "timestamp": timestamp,
            "signature": signature,
            "Content-Type": "application/json",
        }

        try:
            async with session.request(
                method,
                f"{BASE_URL}{path}",
                data=body,
                headers=headers,
                timeout=10,
            ) as response:
                raw_text = await response.text()
                try:
                    data = json.loads(raw_text) if raw_text else {}
                except json.JSONDecodeError:
                    data = {
                        "success": False,
                        "error": f"non-json response status={response.status}",
                        "raw_response": raw_text[:500],
                    }

                if response.status >= 400 and "error" not in data:
                    data["error"] = f"http {response.status}"
                    data["success"] = False
                return data
        except Exception as exc:
            return {"success": False, "error": str(exc)}

    async def _run_pre_order_hook(self):
        if self.pre_order_hook is None:
            return
        await asyncio.to_thread(self.pre_order_hook)

    async def _cancel_order(self, session, product_id, order_id, label):
        if not order_id:
            return {"success": True, "skipped": True}

        payload = {"id": order_id, "product_id": product_id}
        result = await self._request(session, "DELETE", "/v2/orders", payload)
        if result.get("success"):
            self.logger.info("[%s] %s cancelled. id=%s", self.name, label, order_id)
        else:
            self.logger.warning(
                "[%s] %s cancel failed. id=%s error=%s",
                self.name,
                label,
                order_id,
                result.get("error"),
            )
        return result

    async def _place_stoploss(self, session, product_id, qty, sl_price):
        await self._run_pre_order_hook()
        payload = {
            "product_id": product_id,
            "size": qty,
            "side": "buy",
            "order_type": "limit_order",
            "stop_order_type": "stop_loss_order",
            "stop_price": str(sl_price),
            "reduce_only": True,
            "limit_price": str(round(sl_price * 1.1, 0)),
        }
        return await self._request(session, "POST", "/v2/orders", payload)

    async def execute_short_entry(self, session, product_id, symbol, size, entry_reference_price, sl_price, reason):
        total_qty = int(size) * self.multiplier
        results = {
            "account": self.name,
            "qty": {"total_qty": total_qty, "current_open_qty": total_qty},
            "orders": {},
            "entry_reference_price": entry_reference_price,
            "sl_price": sl_price,
        }

        entry_payload = {
            "product_id": product_id,
            "size": total_qty,
            "side": "sell",
            "order_type": "market_order",
        }
        await self._run_pre_order_hook()
        response = await self._request(session, "POST", "/v2/orders", entry_payload)
        if not response.get("success"):
            self.logger.error(
                "[%s] %s entry failed for %s. error=%s",
                self.name,
                reason,
                symbol,
                response.get("error"),
            )
            return results

        results["orders"]["entry"] = response["result"]["id"]
        self.logger.info(
            "[%s] %s sell order placed for %s qty=%s ref_price=%s entry_id=%s",
            self.name,
            reason,
            symbol,
            total_qty,
            entry_reference_price,
            response["result"]["id"],
        )

        sl_response = await self._place_stoploss(session, product_id, total_qty, sl_price)
        if sl_response.get("success"):
            results["orders"]["sl"] = sl_response["result"]["id"]
            self.logger.info(
                "[%s] SL order placed for %s qty=%s sl=%s sl_id=%s",
                self.name,
                symbol,
                total_qty,
                sl_price,
                sl_response["result"]["id"],
            )
        else:
            self.logger.error(
                "[%s] SL order failed for %s qty=%s sl=%s error=%s",
                self.name,
                symbol,
                total_qty,
                sl_price,
                sl_response.get("error"),
            )
        return results

    async def execute_exit(self, session, product_id, symbol, order_data, reason):
        results = {"account": self.name, "orders": {}}
        account_data = next((item for item in order_data if item.get("account") == self.name), None)
        if account_data is None:
            return results

        if account_data is None or "entry" not in account_data.get("orders", {}):
            self.logger.info("[%s] Skipping exit for %s: No entry record found.", self.name, symbol)
            return results
        
        qty_data = account_data.get("qty", {})
        orders = account_data.get("orders", {})
        exit_qty = int(qty_data.get("current_open_qty", qty_data.get("total_qty", 0)))
        await self._cancel_order(session, product_id, orders.get("sl"), "SL")

        if exit_qty <= 0:
            return results

        exit_payload = {
            "product_id": product_id,
            "size": exit_qty,
            "side": "buy",
            "order_type": "market_order",
            "reduce_only": True,
        }
        await self._run_pre_order_hook()
        response = await self._request(session, "POST", "/v2/orders", exit_payload)
        if not response.get("success"):
            self.logger.error(
                "[%s] %s exit failed for %s. error=%s",
                self.name,
                reason,
                symbol,
                response.get("error"),
            )
            return results

        results["orders"]["exit"] = response["result"]["id"]
        self.logger.info(
            "[%s] %s exit order placed for %s qty=%s exit_id=%s",
            self.name,
            reason,
            symbol,
            exit_qty,
            response["result"]["id"],
        )
        return results

    async def cleanup_after_stop(self, product_id, symbol, order_data):
        results = {"account": self.name, "orders": {}}
        account_data = next((item for item in order_data if item.get("account") == self.name), None)
        if account_data is None:
            return results
        if account_data is None:
            return results
        orders = account_data.get("orders", {})
        results["orders"]["sl"] = orders.get("sl")
        self.logger.info("[%s] stop-loss recorded for %s sl_id=%s", self.name, symbol, orders.get("sl"))
        return results


async def _run_parallel_async(accounts_list, action_type, **kwargs):
    if not accounts_list:
        return []

    concurrency = max(1, min(len(accounts_list), 20))
    semaphore = asyncio.Semaphore(concurrency)
    timeout = aiohttp.ClientTimeout(total=15)
    connector = aiohttp.TCPConnector(
        limit=concurrency,
        resolver=aiohttp.ThreadedResolver(),
        family=socket.AF_INET,
        ttl_dns_cache=300,
    )

    async with aiohttp.ClientSession(
        timeout=timeout,
        connector=connector,
        trust_env=False,
    ) as session:
        async def execute_for_account(account):
            async with semaphore:
                trader = AsyncMultiAccountTrader(account, logger)
                trader.pre_order_hook = kwargs.get("pre_order_hook")

                if action_type == "entry":
                    return await trader.execute_short_entry(
                        session,
                        kwargs["product_id"],
                        kwargs["symbol"],
                        kwargs["size"],
                        kwargs["entry_reference_price"],
                        kwargs["sl_price"],
                        kwargs["reason"],
                    )
                if action_type == "exit":
                    return await trader.execute_exit(
                        session,
                        kwargs["product_id"],
                        kwargs["symbol"],
                        kwargs["order_report"],
                        kwargs["reason"],
                    )
                if action_type == "cleanup":
                    return await trader.cleanup_after_stop(
                        kwargs["product_id"],
                        kwargs["symbol"],
                        kwargs["order_report"],
                    )
                raise ValueError(f"Unsupported action_type={action_type}")

        tasks = [execute_for_account(account) for account in accounts_list]
        return await asyncio.gather(*tasks, return_exceptions=False)


def _run_async(coro):
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)

    result = {"value": None, "error": None}

    def runner():
        try:
            result["value"] = asyncio.run(coro)
        except Exception as exc:
            result["error"] = exc

    thread = threading.Thread(target=runner, daemon=True)
    thread.start()
    thread.join()

    if result["error"] is not None:
        raise result["error"]
    return result["value"]


def run_multi_account_entry(
    accounts_list,
    product_id,
    symbol,
    size,
    entry_reference_price,
    sl_price,
    reason,
    pre_order_hook=None,
):
    executable_accounts = get_executable_accounts(accounts_list)
    logger.info(
        "Starting %s across %s executable accounts for %s",
        reason,
        len(executable_accounts),
        symbol,
    )
    return _run_async(
        _run_parallel_async(
            executable_accounts,
            "entry",
            product_id=product_id,
            symbol=symbol,
            size=size,
            entry_reference_price=entry_reference_price,
            sl_price=sl_price,
            reason=reason,
            pre_order_hook=pre_order_hook,
        )
    )


def run_multi_account_exit(accounts_list, product_id, symbol, order_report, reason, pre_order_hook=None):
    executable_accounts = get_executable_accounts(accounts_list)
    logger.info(
        "Starting %s across %s executable accounts for %s",
        reason,
        len(executable_accounts),
        symbol,
    )
    return _run_async(
        _run_parallel_async(
            executable_accounts,
            "exit",
            product_id=product_id,
            symbol=symbol,
            order_report=order_report,
            reason=reason,
            pre_order_hook=pre_order_hook,
        )
    )


def run_multi_account_stop_cleanup(accounts_list, product_id, symbol, order_report):
    executable_accounts = get_executable_accounts(accounts_list)
    logger.info(
        "Recording stop-loss hit across %s executable accounts for %s",
        len(executable_accounts),
        symbol,
    )
    return _run_async(
        _run_parallel_async(
            executable_accounts,
            "cleanup",
            product_id=product_id,
            symbol=symbol,
            order_report=order_report,
        )
    )


def save_state(state_file, state):
    temp_file = f"{state_file}"
    try:
        with open(temp_file, "w", encoding="utf-8") as handle:
            json.dump(state, handle, indent=2)
        os.replace(temp_file, state_file)
    except Exception as exc:
        logger.error("Failed to save state: %s", exc)


def load_state(state_file):
    default_state = {"trade_date": None, "call": {}, "put": {}, "meta": {}}
    if not os.path.exists(state_file):
        return default_state

    try:
        with open(state_file, "r", encoding="utf-8") as handle:
            data = json.load(handle)
        data.setdefault("trade_date", None)
        data.setdefault("call", {})
        data.setdefault("put", {})
        data.setdefault("meta", {})
        return data
    except Exception as exc:
        logger.error("Failed to load state: %s", exc)
        return default_state


def get_prod_by_expiry(asset, expiry_date):
    response = requests.get(
        f"{BASE_URL}/v2/tickers",
        params={
            "contract_types": "call_options,put_options",
            "underlying_asset_symbols": asset,
            "expiry_date": expiry_date,
        },
        headers={"Accept": "application/json"},
        timeout=10,
    )
    response.raise_for_status()
    return pd.DataFrame(response.json().get("result", []))


def get_today_expiry_chain(asset):
    current_day = datetime.now(IST)
    while True:
        expiry = current_day.strftime("%d-%m-%Y")
        chain = get_prod_by_expiry(asset, expiry)
        if not chain.empty:
            logger.info("Universe expiry selected: %s", expiry)
            return expiry, chain
        current_day = current_day + pd.Timedelta(days=1)


def get_spot_price(symbol, get_ltp_crypto):
    ltp = get_ltp_crypto(symbol)
    if ltp is None:
        return None

    try:
        return float(ltp.get("mark_price"))
    except Exception:
        return None


def get_contract_ltp(symbol, get_ltp_crypto):
    ltp = get_ltp_crypto(symbol)
    if ltp is None:
        return None
    try:
        return float(ltp.get("mark_price"))
    except Exception:
        return None


def infer_strike_step(chain):
    strikes = sorted(pd.to_numeric(chain.get("strike_price"), errors="coerce").dropna().unique())
    if len(strikes) < 2:
        return 100.0
    diffs = [round(curr - prev, 8) for prev, curr in zip(strikes, strikes[1:]) if curr > prev]
    positive_diffs = [diff for diff in diffs if diff > 0]
    return min(positive_diffs) if positive_diffs else 100.0


def select_otm_contracts(chain, spot_price, otm_steps):
    if chain.empty:
        raise ValueError("Empty option chain")

    working = chain.copy()
    working["strike_price"] = pd.to_numeric(working["strike_price"], errors="coerce")
    working["mark_price"] = pd.to_numeric(working["mark_price"], errors="coerce")
    working = working.dropna(subset=["strike_price", "product_id", "symbol", "contract_type"])
    if working.empty:
        raise ValueError("Option chain has no valid strikes")

    step = infer_strike_step(working)
    atm = round(spot_price / step) * step
    call_target = atm + (step * otm_steps)
    put_target = atm - (step * otm_steps)

    calls = working[working["contract_type"] == "call_options"].copy()
    puts = working[working["contract_type"] == "put_options"].copy()

    call_choice = calls[calls["strike_price"] >= call_target].sort_values(
        by=["strike_price", "symbol"],
        ascending=[True, True],
    )
    put_choice = puts[puts["strike_price"] <= put_target].sort_values(
        by=["strike_price", "symbol"],
        ascending=[False, True],
    )

    if call_choice.empty:
        calls["distance"] = (calls["strike_price"] - call_target).abs()
        call_choice = calls.sort_values(by=["distance", "strike_price", "symbol"])
    if put_choice.empty:
        puts["distance"] = (puts["strike_price"] - put_target).abs()
        put_choice = puts.sort_values(by=["distance", "strike_price", "symbol"])

    call_contract = call_choice.iloc[0]
    put_contract = put_choice.iloc[0]

    selection = {
        "call": {
            "symbol": call_contract["symbol"],
            "product_id": int(call_contract["product_id"]),
            "strike_price": float(call_contract["strike_price"]),
            "chain_mark_price": float(call_contract.get("mark_price") or 0),
        },
        "put": {
            "symbol": put_contract["symbol"],
            "product_id": int(put_contract["product_id"]),
            "strike_price": float(put_contract["strike_price"]),
            "chain_mark_price": float(put_contract.get("mark_price") or 0),
        },
        "meta": {
            "spot_price": float(spot_price),
            "atm_strike": float(atm),
            "strike_step": float(step),
            "otm_steps": int(otm_steps),
        },
    }
    return selection


def ensure_symbol_subscription(symbol, subscribe_data):
    if symbol:
        subscribe_data(symbol, 1, False, False)
        tm.sleep(0.2)


def get_backtest_db():
    global BACKTEST_DB_CLIENT

    if BACKTEST_DB_CLIENT is not None:
        return BACKTEST_DB_CLIENT

    with BACKTEST_DB_LOCK:
        if BACKTEST_DB_CLIENT is not None:
            return BACKTEST_DB_CLIENT

        repo_root = Path(__file__).resolve().parents[2]
        creds_path = repo_root / "firebase_creds_stockprices.json"
        if not creds_path.exists():
            raise FileNotFoundError(f"Backtest Firestore credentials not found at {creds_path}")

        try:
            backtest_app = firebase_admin.get_app(name="backtest")
        except ValueError:
            backtest_creds = credentials.Certificate(str(creds_path))
            backtest_app = firebase_admin.initialize_app(backtest_creds, name="backtest")

        BACKTEST_DB_CLIENT = firestore.client(app=backtest_app)
        return BACKTEST_DB_CLIENT


def create_live_user_dict_optimized(b_db, strategy_id):
    active_users_ref = (
        b_db.collection("active_trading_configs")
        .where("strategy_id", "==", strategy_id)
        .where("trade_bool", "==", True)
    )

    users = {}
    for doc in active_users_ref.stream():
        data = doc.to_dict()
        data["last_updated"] = ""

        if data.get("active_plan") is None:
            continue

        email = data.get("email_id")
        subscribed_at = data.get("subscribed_at")
        if email is None:
            continue
        if subscribed_at is not None and hasattr(subscribed_at, "isoformat"):
            data["subscribed_at"] = subscribed_at.isoformat()
        users[email] = data
    return users


def refresh_live_users(live_users, strategy_id,b_db):
    if live_users is None:
        return {}

    try:
        refreshed_users = create_live_user_dict_optimized(b_db, strategy_id)
        live_users.clear()
        live_users.update(refreshed_users)
        logger.info("Refreshed live users before order placement. active_users=%s", len(live_users))
    except Exception as exc:
        logger.warning("Live user refresh failed before order placement: %s", exc)

    return live_users


def build_leg_state(side, contract, reference_price, sl_price, qty, order_report, reason, reentry_count):
    timestamp = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S")
    return {
        "side": side,
        "symbol": contract["symbol"],
        "product_id": int(contract["product_id"]),
        "strike_price": float(contract["strike_price"]),
        "entry_price": float(reference_price),
        "original_entry_price": float(reference_price),
        "sl_price": float(sl_price),
        "qty": int(qty),
        "order_report": order_report,
        "status": "OPEN",
        "reentry_pending": False,
        "reentry_count": int(reentry_count),
        "entry_reason": reason,
        "entry_time": timestamp,
        "last_action_time": timestamp,
    }


def format_trade_timestamp(timestamp_value):
    if not timestamp_value:
        return datetime.now(IST).strftime("%d-%m-%Y %H:%M:%S")

    if isinstance(timestamp_value, datetime):
        return timestamp_value.strftime("%d-%m-%Y %H:%M:%S")

    for fmt in ("%Y-%m-%d %H:%M:%S", "%d-%m-%Y %H:%M:%S"):
        try:
            return datetime.strptime(str(timestamp_value), fmt).strftime("%d-%m-%Y %H:%M:%S")
        except ValueError:
            continue

    logger.warning("Unexpected timestamp format for trade record: %s", timestamp_value)
    return str(timestamp_value)


def calculate_pnl(entry_price, exit_price, qty, position="SHORT"):
    entry_price = float(entry_price)
    exit_price = float(exit_price)
    qty = int(qty)
    position = str(position or "SHORT").upper()

    lotsize = 0.001
    
    if position == "LONG":
        pnl = (exit_price - entry_price) * qty
    else:
        pnl = (entry_price - exit_price) * qty
    return round(pnl, 4)


def build_trade_record(leg, exit_price, exit_time, position="SHORT"):
    entry_price = float(leg.get("entry_price", 0))
    qty = int(leg.get("qty", 0))
    return {
        "symbol": leg.get("symbol"),
        "position": str(position).upper(),
        "qty": qty,
        "entry_price": entry_price,
        "entry_time": format_trade_timestamp(leg.get("entry_time")),
        "exit_price": float(exit_price),
        "exit_time": format_trade_timestamp(exit_time),
        "pnl": calculate_pnl(entry_price, exit_price, qty, position=position),
    }


def persist_closed_trade(vault_db, strategy_id, leg, exit_price, exit_time, position="SHORT"):
    if not leg:
        return False

    try:
        trade_data = build_trade_record(leg, exit_price, exit_time, position=position)
    except Exception as exc:
        logger.warning("Failed to build trade record for %s: %s", leg.get("symbol"), exc)
        return False

    return save_today_trade(vault_db, strategy_id, trade_data)


def enter_leg(side, contract, qty, sl_multiplier, accounts, get_ltp_crypto, state, strategy_id, live_users,b_db):
    ltp = get_contract_ltp(contract["symbol"], get_ltp_crypto)
    entry_reference_price = float(ltp if ltp is not None else contract.get("chain_mark_price", 0))
    if entry_reference_price <= 0:
        logger.warning("Skipping %s entry because price was unavailable for %s", side, contract["symbol"])
        return False

    sl_price = round(entry_reference_price * sl_multiplier, 0)
    reason = "INITIAL_ENTRY" if not state.get(side) else "RE_ENTRY"
    existing_state = state.get(side, {})
    reentry_count = int(existing_state.get("reentry_count", 0))
    if reason == "RE_ENTRY":
        reentry_count += 1

    refresh_live_users(live_users, strategy_id,b_db)
    accounts = sync_accounts_from_live_users(live_users)

    order_report = run_multi_account_entry(
        accounts,
        int(contract["product_id"]),
        contract["symbol"],
        int(qty),
        entry_reference_price,
        sl_price,
        reason,
        pre_order_hook=None)#lambda: refresh_live_users(live_users, strategy_id,b_db),
    

    leg_state = build_leg_state(side, contract, entry_reference_price, sl_price, qty, order_report, reason, reentry_count)
    if existing_state:
        leg_state["original_entry_price"] = float(existing_state.get("original_entry_price", entry_reference_price))

    state[side] = leg_state
    logger.info(
        "%s trade taken: %s sell @ %.2f | strike=%.2f | sl=%.2f | reason=%s",
        side.upper(),
        contract["symbol"],
        entry_reference_price,
        float(contract["strike_price"]),
        sl_price,
        reason,
    )
    return True


def exit_leg(side, accounts, state, reason, strategy_id, live_users, b_db, vault_db, get_ltp_crypto):
    leg = state.get(side, {})
    if not leg:
        return

    refresh_live_users(live_users, strategy_id,b_db)
    accounts = sync_accounts_from_live_users(live_users)

    run_multi_account_exit(
        accounts,
        int(leg["product_id"]),
        leg["symbol"],
        leg.get("order_report", []),
        reason,
        pre_order_hook=None)#lambda: refresh_live_users(live_users, strategy_id,b_db),

    exit_price = get_contract_ltp(leg["symbol"], get_ltp_crypto)
    if exit_price is None:
        exit_price = float(leg.get("entry_price", 0))
        logger.warning(
            "%s exit price unavailable for %s. Falling back to entry_price=%.2f",
            side.upper(),
            leg["symbol"],
            exit_price,
        )

    exit_time = datetime.now(IST)
    persist_closed_trade(vault_db, strategy_id, leg, exit_price, exit_time, position="SHORT")

    logger.info(
        "%s exit triggered: %s | reason=%s | last_ref_entry=%.2f | exit_price=%.2f",
        side.upper(),
        leg["symbol"],
        reason,
        float(leg.get("entry_price", 0)),
        float(exit_price),
    )
    state[side] = {}


def mark_stoploss_hit(side, accounts, state, current_price, live_users, strategy_id, b_db, vault_db):
    leg = state.get(side, {})
    if not leg or leg.get("status") != "OPEN":
        return

    refresh_live_users(live_users, strategy_id,b_db)
    accounts = sync_accounts_from_live_users(live_users)

    run_multi_account_stop_cleanup(
        accounts,
        int(leg["product_id"]),
        leg["symbol"],
        leg.get("order_report", []),
    )

    stop_hit_time = datetime.now(IST)
    persist_closed_trade(vault_db, strategy_id, leg, current_price, stop_hit_time, position="SHORT")

    leg["status"] = "STOPPED"
    leg["reentry_pending"] = True
    leg["stop_hit_price"] = float(current_price)
    leg["stop_hit_time"] = stop_hit_time.strftime("%Y-%m-%d %H:%M:%S")
    leg["last_action_time"] = leg["stop_hit_time"]
    logger.info(
        "%s stop-loss hit: %s @ %.2f | original_entry=%.2f | waiting_for_reentry_at_or_below=%.2f",
        side.upper(),
        leg["symbol"],
        float(current_price),
        float(leg["original_entry_price"]),
        float(leg["original_entry_price"]),
    )


def maybe_reenter_leg(side, accounts, qty, sl_multiplier, get_ltp_crypto, state, max_re_entries, strategy_id, live_users,b_db):
    leg = state.get(side, {})
    if not leg or not leg.get("reentry_pending"):
        return False

    if leg['reentry_count'] >=  max_re_entries:
        return False
    
    current_price = get_contract_ltp(leg["symbol"], get_ltp_crypto)
    if current_price is None:
        return False

    original_entry = float(leg["original_entry_price"])
    if current_price > original_entry:
        return False

    contract = {
        "symbol": leg["symbol"],
        "product_id": int(leg["product_id"]),
        "strike_price": float(leg["strike_price"]),
        "chain_mark_price": current_price,
    }
    
    logger.info(
        "%s re-entry condition met: %s current_price=%.2f original_entry=%.2f",
        side.upper(),
        leg["symbol"],
        float(current_price),
        original_entry,
    )
    return enter_leg(side, contract, qty, sl_multiplier, accounts, get_ltp_crypto, state, strategy_id, live_users,b_db)


def reset_for_new_day(state, trade_date):
    state["trade_date"] = trade_date
    state["call"] = {}
    state["put"] = {}
    state["meta"] = {"selection_done": False, "expiry": None, "session_key": None}


def build_session_config(key, label, entry_time, exit_time, otm_steps):
    return {
        "key": key,
        "label": label,
        "entry_time": entry_time,
        "exit_time": exit_time,
        "otm_steps": int(otm_steps),
    }


def is_time_in_window(current_time, start_time, end_time):
    if start_time <= end_time:
        return start_time <= current_time < end_time
    return current_time >= start_time or current_time < end_time


def get_active_session(now_time, sessions):
    for session in sessions:
        if is_time_in_window(now_time, session["entry_time"], session["exit_time"]):
            return session
    return None


def reset_for_new_session(state, trade_date, session):
    reset_for_new_day(state, trade_date)
    state["meta"]["session_key"] = session["key"]


def is_leg_open(leg_state):
    return bool(leg_state) and leg_state.get("status") == "OPEN"


def strategy_state_changed(state_file, state):
    save_state(
        state_file,
        {
            "trade_date": state.get("trade_date"),
            "call": state.get("call", {}),
            "put": state.get("put", {}),
            "meta": state.get("meta", {}),
        },
    )


def parse_accounts_from_env():
    raw = os.getenv("MULTI_ACCOUNTS_JSON", "").strip()
    if raw:
        try:
            accounts = json.loads(raw)
            if isinstance(accounts, list) and accounts:
                return accounts
        except json.JSONDecodeError as exc:
            logger.error("Invalid MULTI_ACCOUNTS_JSON: %s", exc)

    return [
        {
            "name": "ac1",
            "api_key": "KmHppWbDUJJjnGPjHTVEkBDa44DdXV",
            "api_secret": "Y0wSlYoLm75D9g5GmNr2CwB0Xzo2dpPpmPy9lFz8PGn7SUJZQXgoeHAnlzSD",
            "multiplier": 1,
        }
    ]


def create_strategy_payload(exec_symbol, payload):
    if payload:
        position_dict[exec_symbol] = payload
    elif exec_symbol in position_dict:
        del position_dict[exec_symbol]
    return dict(position_dict)


def build_position_payload(side, qty, avg_price):
    return {
        "side": side,
        "qty": int(qty),
        "avg_price": float(avg_price),
        "timestamp": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S"),
    }


def send_position_signal(signal_snapshot, url, strategy_id):
    if not url:
        logger.info("INTERNAL_POSITION_ENDPOINT not configured, skipping website position update")
        return

    snapshot = dict(signal_snapshot or {})
    snapshot["strategy_id"] = strategy_id

    try:
        response = requests.post(
            url,
            data=json.dumps(snapshot),
            headers={"Content-Type": "application/json"},
            timeout=3,
        )
        if response.status_code != 200:
            logger.warning("Position update failed: %s", response.text)
        else:
            logger.info("Position update sent successfully")
    except Exception as exc:
        logger.warning("Internal position update error: %s", exc)


def sync_position_snapshot(state, strategy_id, internal_position_endpoint, live_users,vault_db):
    global position_dict

    active_positions = {}
    for side_key in ("call", "put"):
        leg = state.get(side_key, {})
        if not leg or leg.get("status") != "OPEN":
            continue

        exec_symbol = leg["symbol"]
        payload = build_position_payload("SELL", leg.get("qty", 0), leg.get("entry_price", 0))
        active_positions[exec_symbol] = payload

    position_dict = {}
    for exec_symbol, payload in active_positions.items():
        create_strategy_payload(exec_symbol, payload)


    signal_snapshot = {
        "strategy_id": strategy_id,
        "timestamp": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S"),
        "users": live_users or {},
        "strategy_position": dict(position_dict),
    }

    strategy_snapshot = {}
    #strategy_position = payload.get("strategy_position", {})
    strategy_snapshot['strategy_position'] = position_dict
    strategy_snapshot['users'] = live_users

    save_strategy_positions(strategy_id, strategy_snapshot,vault_db)

    send_position_signal(signal_snapshot, internal_position_endpoint, strategy_id)


def save_strategy_positions(strategy_id: str, snapshot: dict,vault_db):
    """
    Saves the latest strategy position snapshot.
    Removes symbols with qty == 0.
    Deletes document if no active positions remain.
    """
    doc_ref = vault_db.collection("positions").document(strategy_id)

    cleaned_snapshot = {}
    deleted_position = {}
    STRATEGY_SNAP = snapshot.get("strategy_position", {})
    
    for symbol, data in STRATEGY_SNAP.items():
        qty = data.get("qty")

        if qty is None:
            logger.error(f"Missing qty for symbol {symbol}")
            continue

        # ✅ skip closed positions
        if qty == 0:
            deleted_position[symbol] = data
            continue

        cleaned_snapshot[symbol] = data

    snapshot["strategy_position"] = cleaned_snapshot
    if len(deleted_position.keys()) > 0:   
        logger.info(f"positions closed for {strategy_id}-{deleted_position}, document deleted")
    
    doc_ref.delete()
    doc_ref.set(snapshot)
    logger.info(f"Positions saved for strategy {strategy_id}")

def decrypt_key(encrypted_string: str) -> str:
    """
    encrypted_string format: iv_hex:tag_hex:ciphertext_hex
    """
    if not encrypted_string or ":" not in encrypted_string:
        raise ValueError("Invalid encrypted token format")

    try:
        iv_hex, tag_hex, encrypted_hex = encrypted_string.split(":")
        iv = bytes.fromhex(iv_hex)
        auth_tag = bytes.fromhex(tag_hex)
        ciphertext = bytes.fromhex(encrypted_hex)

        aesgcm = AESGCM(AES_KEY)
        decrypted = aesgcm.decrypt(iv, ciphertext + auth_tag, None)
        return decrypted.decode("utf-8")

    except Exception as e:
        raise RuntimeError("Access token decryption failed") from e

def parse_accounts_from_live_users(live_users: dict) -> list:
    """
    Converts the dynamic live_users dict into the list format 
    expected by AsyncMultiAccountTrader.
    """
    accounts = []
    
    # Ensure live_users is not None
    if not live_users:
        return accounts

    for email, user_data in live_users.items():
        # Only process users who are active
        if user_data.get("trade_bool") is True:
            broker_details = user_data.get("broker_details", {})
            enc_api_key = broker_details.get("Api_Key")
            enc_api_secret = broker_details.get("Api_Client_Secret")

            if enc_api_key and enc_api_secret:
                try:
                    accounts.append({
                        "name": email,
                        "api_key": decrypt_key(enc_api_key),
                        "api_secret": decrypt_key(enc_api_secret),
                        "multiplier": int(user_data.get("multiplier", 1))
                    })
                except Exception as exc:
                    logger.error("Failed to decrypt keys for %s: %s", email, exc)
    
    return accounts

def get_decrypted_credential(encrypted_str):
    if encrypted_str in DECRYPTION_CACHE:
        return DECRYPTION_CACHE[encrypted_str]
    
    # Replace with your actual decryption logic
    decrypted = decrypt_key(encrypted_str) 
    DECRYPTION_CACHE[encrypted_str] = decrypted
    return decrypted

def sync_accounts_from_live_users(live_users: dict):
    if not live_users:
        return []
    
    new_accounts = []
    for email, data in live_users.items():
        if not data or data.get("trade_bool") is not True:
            continue

        trading_mode = str(data.get("trading_mode", "PAPER")).upper()
        if trading_mode == "PAPER":
            continue

        broker = data.get("broker_details") or {}
        if not isinstance(broker, dict):
            logger.warning("Skipping %s: invalid broker_details=%r", email, broker)
            continue

        api_key = broker.get("Api_Key")
        api_secret = broker.get("Api_Client_Secret")
        if not api_key or not api_secret:
            logger.warning("Skipping %s: missing broker credentials", email)
            continue

        new_accounts.append({
            "name": email,
            "api_key": get_decrypted_credential(api_key),
            "api_secret": get_decrypted_credential(api_secret),
            "multiplier": int(data.get("multiplier", 1)),
            "trading_mode": trading_mode,
        })

    return new_accounts


def get_executable_accounts(accounts_list: list) -> list:
    executable_accounts = []
    skipped_paper_accounts = []

    for account in accounts_list or []:
        trading_mode = str(account.get("trading_mode", "PAPER")).upper()
        if trading_mode == "PAPER":
            skipped_paper_accounts.append(account.get("name", "UNKNOWN"))
            continue
        executable_accounts.append(account)

    if skipped_paper_accounts:
        logger.info(
            "Skipping broker order execution for PAPER accounts: %s",
            skipped_paper_accounts,
        )

    return executable_accounts


def run_strategy(live_users, subscribe_data, get_ltp_crypto, get_candles_crypto,vault_db,b_db):
    del get_candles_crypto

    global logger,BASE_DIR,BASE_URL
    global IST,logger,position_dict
    global state_file,CRYPTO_SECRET_KEY,AES_KEY,strategy_id,DECRYPTION_CACHE

    BASE_DIR = Path(__file__).resolve().parent
    BASE_URL = "https://api.india.delta.exchange"
    IST = ZoneInfo("Asia/Kolkata")
    logger = logging.getLogger(__name__)

    position_dict = {}
    DECRYPTION_CACHE = {}
    strategy_name = "BTC_ShortStrangle"


    if strategy_name not in str(BASE_DIR):    
        env_path = BASE_DIR / f"strategies/{strategy_name}/.env"
        state_file = str(BASE_DIR / f"strategies/{strategy_name}/positions.json")

    else:
        env_path = BASE_DIR / ".env"
        state_file = str(BASE_DIR / "positions.json")


    load_dotenv(dotenv_path=env_path if env_path.exists() else None, override=True)

    CRYPTO_SECRET_KEY = os.environ.get("CRYPTO_SECRET")
    
    if not CRYPTO_SECRET_KEY:
        raise RuntimeError("CRYPTO_SECRET_KEY environment variable not set")

    try:
        AES_KEY = bytes.fromhex(CRYPTO_SECRET_KEY)
    except ValueError:
        raise RuntimeError("CRYPTO_SECRET_KEY must be hex encoded")

    if len(AES_KEY) != 32:
        raise RuntimeError("CRYPTO_SECRET_KEY must be 32 bytes (64 hex chars)")

    logger = setup_logger(strategy_name, os.getenv("LOG_DIR", "logs"))

    #print(env_path)
    #print(os.getenv("STR1_ENTRY_TIME","NOT FOUND"))
    strategy_id = os.getenv("STRATEGY_ID", strategy_name)

    main_symbol = os.getenv("SYMBOL", "BTCUSD")
    underlying = os.getenv("UNDERLYING", "BTC")
    qty = int(os.getenv("QTY", "1"))

    str1_otm_steps = int(os.getenv("STR1_OTM_STEPS", "5"))
    str1_entry_time = datetime.strptime(os.getenv("STR1_ENTRY_TIME", "09:35"), "%H:%M").time()
    str1_exit_time = datetime.strptime(os.getenv("STR1_EXIT_TIME", "17:00"), "%H:%M").time()
    
    str2_otm_steps = int(os.getenv("STR2_OTM_STEPS", "10"))
    str2_entry_time = datetime.strptime(os.getenv("STR2_ENTRY_TIME", "00:00"), "%H:%M").time()
    str2_exit_time = datetime.strptime(os.getenv("STR2_EXIT_TIME", "09:30"), "%H:%M").time()
    
    sl_multiplier = float(os.getenv("STOPLOSS_MULTIPLIER", "3.0"))
    poll_interval = float(os.getenv("POLL_INTERVAL_SECONDS", "1"))
    
    max_re_entries = int(os.getenv("MAX_REENTRIES", "1"))
    RESET_POSITIONS_ON_START = str(os.getenv("RESET_POSITIONS_ON_START", "YES"))
    #accounts = parse_accounts_from_env()
    accounts = sync_accounts_from_live_users(live_users)
    internal_position_endpoint = os.getenv("INTERNAL_POSITION_ENDPOINT", "").strip()
    state = load_state(state_file)
    sessions = [
        build_session_config("STR2", "BTC 00:00 STRANGLE", str2_entry_time, str2_exit_time, str2_otm_steps),
        build_session_config("STR1", "BTC 09:35 STRANGLE", str1_entry_time, str1_exit_time, str1_otm_steps),
    ]
    session_lookup = {session["key"]: session for session in sessions}

    logger.info("--- %s STRATEGY STARTED ---", strategy_name)
    logger.info(
        "symbol=%s underlying=%s qty=%s sl_multiplier=%s accounts=%s",
        main_symbol,
        underlying,
        qty,
        sl_multiplier,
        len(accounts),
    )
    for session in sessions:
        logger.info(
            "Configured session=%s entry=%s exit=%s otm_steps=%s",
            session["label"],
            session["entry_time"].strftime("%H:%M"),
            session["exit_time"].strftime("%H:%M"),
            session["otm_steps"],
        )

    # subscribe data
    subscribe_data(main_symbol)
    last_session_key = None

    if RESET_POSITIONS_ON_START == "YES":
        logger.info("Resetting positions on start as per configuration")
        reset_for_new_day(state, None)
        strategy_state_changed(state_file, state)
        sync_position_snapshot(state, strategy_id, internal_position_endpoint, live_users,vault_db)
    
    try:
        
        while True:

            now = datetime.now(IST)
            trade_date = now.strftime("%Y-%m-%d")
            active_session = get_active_session(now.time(), sessions)
            strategy_started = is_leg_open(state.get("call", {})) or is_leg_open(state.get("put", {}))

            if active_session is None:
                meta = state.get("meta", {})
                pending_exit_session = session_lookup.get(meta.get("session_key"))
                if strategy_started and pending_exit_session is not None:
                    if is_leg_open(state.get("call", {})):
                        exit_leg("call", accounts, state, "EOD_EXIT", strategy_id, live_users, b_db, vault_db, get_ltp_crypto)
                        sync_position_snapshot(state, strategy_id, internal_position_endpoint, live_users,vault_db)
                    if is_leg_open(state.get("put", {})):
                        exit_leg("put", accounts, state, "EOD_EXIT", strategy_id, live_users, b_db, vault_db, get_ltp_crypto)
                        sync_position_snapshot(state, strategy_id, internal_position_endpoint, live_users,vault_db)
                    state["meta"]["selection_done"] = True
                    state["meta"]["session_key"] = pending_exit_session["key"]
                    strategy_state_changed(state_file, state)
                    logger.info(
                        "Session exit complete outside active window for %s session=%s",
                        trade_date,
                        pending_exit_session["key"],
                    )

                if last_session_key is not None:
                    logger.info("No active session. Waiting for next configured window.")
                    last_session_key = None
                tm.sleep(poll_interval)
                continue

            meta = state.get("meta", {})
            session_key = active_session["key"]
            strategy_type = active_session["label"]
            entry_time = active_session["entry_time"]
            exit_time = active_session["exit_time"]
            otm_steps = active_session["otm_steps"]

            if last_session_key != session_key:
                logger.info(
                    "Active session=%s trade_date=%s entry=%s exit=%s otm_steps=%s",
                    strategy_type,
                    trade_date,
                    entry_time.strftime("%H:%M"),
                    exit_time.strftime("%H:%M"),
                    otm_steps,
                )
                last_session_key = session_key

            if state.get("trade_date") != trade_date or meta.get("session_key") != session_key:
                reset_for_new_session(state, trade_date, active_session)
                strategy_state_changed(state_file, state)
                sync_position_snapshot(state, strategy_id, internal_position_endpoint, live_users,vault_db)
                logger.info("State reset for trade_date=%s session=%s", trade_date, session_key)
                meta = state.get("meta", {})

            if strategy_started and now.time() >= exit_time:
                if is_leg_open(state.get("call", {})):
                    exit_leg("call", accounts, state, "EOD_EXIT", strategy_id, live_users, b_db, vault_db, get_ltp_crypto)
                    sync_position_snapshot(state, strategy_id, internal_position_endpoint, live_users,vault_db)
                if is_leg_open(state.get("put", {})):
                    exit_leg("put", accounts, state, "EOD_EXIT", strategy_id, live_users, b_db, vault_db, get_ltp_crypto)
                    sync_position_snapshot(state, strategy_id, internal_position_endpoint, live_users,vault_db)
                state["meta"]["selection_done"] = True
                state["meta"]["session_key"] = session_key
                strategy_state_changed(state_file, state)
                logger.info("Session exit complete for %s session=%s", trade_date, session_key)
                tm.sleep(poll_interval)
                continue

            if now.time() >= entry_time and not state.get("meta", {}).get("selection_done", False):
                spot_price = get_spot_price(main_symbol, get_ltp_crypto)
                if spot_price is not None:
                    meta = state.get("meta", {})
                    selection = meta.get("selection")
                    expiry = meta.get("expiry")

                    if not selection:
                        expiry, chain = get_today_expiry_chain(underlying)
                        selection = select_otm_contracts(chain, spot_price, otm_steps)

                    for side in ("call", "put"):
                        ensure_symbol_subscription(selection[side]["symbol"], subscribe_data)

                    tm.sleep(0.5)
                    entry_ok_call = bool(state.get("call")) or enter_leg(
                        "call",
                        selection["call"],
                        qty,
                        sl_multiplier,
                        accounts,
                        get_ltp_crypto,
                        state,
                        strategy_id,
                        live_users,
                        b_db)
                    
                    entry_ok_put = bool(state.get("put")) or enter_leg(
                        "put",
                        selection["put"],
                        qty,
                        sl_multiplier,
                        accounts,
                        get_ltp_crypto,
                        state,
                        strategy_id,
                        live_users,
                        b_db)

                    state["meta"] = {
                        "selection_done": bool(entry_ok_call and entry_ok_put),
                        "expiry": expiry,
                        "selection": selection,
                        "selection_time": now.strftime("%Y-%m-%d %H:%M:%S"),
                        "session_key": session_key,
                    }
                    logger.info(
                        "Session strikes selected: session=%s ATM=%.2f step=%.2f call=%s(%.2f) put=%s(%.2f)",
                        session_key,
                        float(selection["meta"]["atm_strike"]),
                        float(selection["meta"]["strike_step"]),
                        selection["call"]["symbol"],
                        float(selection["call"]["strike_price"]),
                        selection["put"]["symbol"],
                        float(selection["put"]["strike_price"]),
                    )
                    strategy_state_changed(state_file, state)
                    sync_position_snapshot(state, strategy_id, internal_position_endpoint, live_users,vault_db)

            for side in ("call", "put"):
                leg = state.get(side, {})
                if not leg:
                    continue

                current_price = get_contract_ltp(leg["symbol"], get_ltp_crypto)
                if current_price is None:
                    continue

                if leg.get("status") == "OPEN" and current_price >= float(leg["sl_price"]):
                    mark_stoploss_hit(side, accounts, state, current_price, live_users, strategy_id, b_db, vault_db)
                    strategy_state_changed(state_file, state)
                    sync_position_snapshot(state, strategy_id, internal_position_endpoint, live_users,vault_db)
                    continue

                if leg.get("reentry_pending"):
                    if maybe_reenter_leg(
                        side,
                        accounts,
                        qty,
                        sl_multiplier,
                        get_ltp_crypto,
                        state,
                        max_re_entries,
                        strategy_id,
                        live_users,
                        b_db):
                        strategy_state_changed(state_file, state)
                        sync_position_snapshot(state, strategy_id, internal_position_endpoint, live_users,vault_db)

            tm.sleep(poll_interval)
    except Exception as exc:
        logger.exception("Strategy failed: %s", exc)

    logger.info("--- STRATEGY STOPPED ---")
