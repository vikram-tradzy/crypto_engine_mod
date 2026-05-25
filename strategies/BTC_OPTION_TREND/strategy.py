import json
import logging
import os
import time as tm
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
import hashlib
import hmac
import pandas as pd
import requests
from dotenv import load_dotenv


BASE_DIR = Path(__file__).resolve().parent
BASE_URL = "https://api.india.delta.exchange"

IST = ZoneInfo("Asia/Kolkata")
logger = logging.getLogger(__name__)
position_dict = {}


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


class MultiAccountTrader:
    def __init__(self, account, strategy_logger):
        self.name = account["name"]
        self.api_key = account["api_key"]
        self.api_secret = account["api_secret"]
        self.multiplier = int(account.get("multiplier", 1))
        self.logger = strategy_logger

    def _generate_signature(self, method, timestamp, path, query_string, payload):
        signature_data = method + timestamp + path + query_string + payload
        return hmac.new(
            bytes(self.api_secret, "utf-8"),
            bytes(signature_data, "utf-8"),
            hashlib.sha256,
        ).hexdigest()

    def _request(self, method, path, payload=None):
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
            response = requests.request(
                method,
                f"{BASE_URL}{path}",
                data=body,
                headers=headers,
                timeout=10,
            )
            return response.json()
        except Exception as exc:
            return {"success": False, "error": str(exc)}

    def _cancel_order(self, product_id, order_id, label):
        if not order_id:
            return {"success": True, "skipped": True}

        payload = {"id": order_id, "product_id": product_id}
        result = self._request("DELETE", "/v2/orders", payload)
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

    def _place_stoploss(self, product_id, qty, sl_price):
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
        return self._request("POST", "/v2/orders", payload)

    def execute_short_entry(self, product_id, symbol, size, entry_reference_price, sl_price, reason):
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
        response = self._request("POST", "/v2/orders", entry_payload)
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

        sl_response = self._place_stoploss(product_id, total_qty, sl_price)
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

    def execute_exit(self, product_id, symbol, order_data, reason):
        results = {"account": self.name, "orders": {}}
        account_data = next((item for item in order_data if item.get("account") == self.name), None)
        if account_data is None:
            return results

        qty_data = account_data.get("qty", {})
        orders = account_data.get("orders", {})
        exit_qty = int(qty_data.get("current_open_qty", qty_data.get("total_qty", 0)))
        self._cancel_order(product_id, orders.get("sl"), "SL")

        if exit_qty <= 0:
            return results

        exit_payload = {
            "product_id": product_id,
            "size": exit_qty,
            "side": "buy",
            "order_type": "market_order",
            "reduce_only": True,
        }
        response = self._request("POST", "/v2/orders", exit_payload)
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

    def cleanup_after_stop(self, product_id, symbol, order_data):
        results = {"account": self.name, "orders": {}}
        account_data = next((item for item in order_data if item.get("account") == self.name), None)
        if account_data is None:
            return results

        orders = account_data.get("orders", {})
        results["orders"]["sl"] = orders.get("sl")
        self.logger.info("[%s] stop-loss recorded for %s sl_id=%s", self.name, symbol, orders.get("sl"))
        return results


def _run_parallel(accounts_list, fn_builder):
    if not accounts_list:
        return []

    output = []
    with ThreadPoolExecutor(max_workers=len(accounts_list)) as executor:
        futures = [executor.submit(fn_builder(account)) for account in accounts_list]
        for future in futures:
            output.append(future.result())
    return output


def run_multi_account_entry(accounts_list, product_id, symbol, size, entry_reference_price, sl_price, reason):
    logger.info("Starting %s across %s accounts for %s", reason, len(accounts_list), symbol)

    def build(account):
        trader = MultiAccountTrader(account, logger)
        return lambda: trader.execute_short_entry(
            product_id,
            symbol,
            size,
            entry_reference_price,
            sl_price,
            reason,
        )

    return _run_parallel(accounts_list, build)


def run_multi_account_exit(accounts_list, product_id, symbol, order_report, reason):
    logger.info("Starting %s across %s accounts for %s", reason, len(accounts_list), symbol)

    def build(account):
        trader = MultiAccountTrader(account, logger)
        return lambda: trader.execute_exit(product_id, symbol, order_report, reason)

    return _run_parallel(accounts_list, build)


def run_multi_account_stop_cleanup(accounts_list, product_id, symbol, order_report):
    logger.info("Recording stop-loss hit across %s accounts for %s", len(accounts_list), symbol)

    def build(account):
        trader = MultiAccountTrader(account, logger)
        return lambda: trader.cleanup_after_stop(product_id, symbol, order_report)

    return _run_parallel(accounts_list, build)


def save_state(state_file, state):
    temp_file = f"{state_file}.tmp"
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


def enter_leg(side, contract, qty, sl_multiplier, accounts, get_ltp_crypto, state):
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

    order_report = run_multi_account_entry(
        accounts,
        int(contract["product_id"]),
        contract["symbol"],
        int(qty),
        entry_reference_price,
        sl_price,
        reason,
    )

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


def exit_leg(side, accounts, state, reason):
    leg = state.get(side, {})
    if not leg:
        return

    run_multi_account_exit(
        accounts,
        int(leg["product_id"]),
        leg["symbol"],
        leg.get("order_report", []),
        reason,
    )
    logger.info(
        "%s exit triggered: %s | reason=%s | last_ref_entry=%.2f",
        side.upper(),
        leg["symbol"],
        reason,
        float(leg.get("entry_price", 0)),
    )
    state[side] = {}


def mark_stoploss_hit(side, accounts, state, current_price):
    leg = state.get(side, {})
    if not leg or leg.get("status") != "OPEN":
        return

    run_multi_account_stop_cleanup(
        accounts,
        int(leg["product_id"]),
        leg["symbol"],
        leg.get("order_report", []),
    )

    leg["status"] = "STOPPED"
    leg["reentry_pending"] = True
    leg["stop_hit_price"] = float(current_price)
    leg["stop_hit_time"] = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S")
    leg["last_action_time"] = leg["stop_hit_time"]
    logger.info(
        "%s stop-loss hit: %s @ %.2f | original_entry=%.2f | waiting_for_reentry_at_or_below=%.2f",
        side.upper(),
        leg["symbol"],
        float(current_price),
        float(leg["original_entry_price"]),
        float(leg["original_entry_price"]),
    )


def maybe_reenter_leg(side, accounts, qty, sl_multiplier, get_ltp_crypto, state,max_re_entries):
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
    return enter_leg(side, contract, qty, sl_multiplier, accounts, get_ltp_crypto, state)


def reset_for_new_day(state, trade_date):
    state["trade_date"] = trade_date
    state["call"] = {}
    state["put"] = {}
    state["meta"] = {"selection_done": False, "expiry": None}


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


def run_strategy(live_users, subscribe_data, get_ltp_crypto, get_candles_crypto,vault_db):
    del get_candles_crypto

    global logger

    strategy_name = "BTC_ShortStrangle"
    env_path = BASE_DIR / f"strategies/{strategy_name}.env"
    load_dotenv(dotenv_path=env_path if env_path.exists() else None, override=True)

    logger = setup_logger(strategy_name, os.getenv("LOG_DIR", "logs"))

    strategy_id = os.getenv("STRATEGY_ID", strategy_name)
    main_symbol = os.getenv("SYMBOL", "BTCUSD")
    underlying = os.getenv("UNDERLYING", "BTC")
    qty = int(os.getenv("QTY", "1"))
    otm_steps = int(os.getenv("OTM_STEPS", "5"))
    entry_time = datetime.strptime(os.getenv("ENTRY_TIME", "09:35"), "%H:%M").time()
    exit_time = datetime.strptime(os.getenv("EXIT_TIME", "17:00"), "%H:%M").time()
    sl_multiplier = float(os.getenv("STOPLOSS_MULTIPLIER", "3.0"))
    poll_interval = float(os.getenv("POLL_INTERVAL_SECONDS", "1"))
    state_file = str(BASE_DIR / f"strategies/{strategy_name}/positions.json")
    max_re_entries = int(os.getenv("MAX_REENTRIES", "1"))
    accounts = parse_accounts_from_env()
    internal_position_endpoint = os.getenv("INTERNAL_POSITION_ENDPOINT", "").strip()


    state = load_state(state_file)
    today = datetime.now(IST).strftime("%Y-%m-%d")
    if state.get("trade_date") != today:
        reset_for_new_day(state, today)
        strategy_state_changed(state_file, state)
        sync_position_snapshot(state, strategy_id, internal_position_endpoint, live_users,vault_db)

    logger.info("--- STRATEGY STARTED: %s ---", strategy_name)
    logger.info(
        "symbol=%s underlying=%s qty=%s otm_steps=%s entry_time=%s exit_time=%s sl_multiplier=%s accounts=%s",
        main_symbol,
        underlying,
        qty,
        otm_steps,
        entry_time.strftime("%H:%M"),
        exit_time.strftime("%H:%M"),
        sl_multiplier,
        len(accounts),
    )

    # subscribe data
    subscribe_data(main_symbol)
    
    try:
        while True:
            now = datetime.now(IST)
            trade_date = now.strftime("%Y-%m-%d")

            if state.get("trade_date") != trade_date:
                reset_for_new_day(state, trade_date)
                strategy_state_changed(state_file, state)
                sync_position_snapshot(state, strategy_id, internal_position_endpoint, live_users,vault_db)
                logger.info("State reset for new trade date: %s", trade_date)

            if now.time() >= exit_time:
                if is_leg_open(state.get("call", {})):
                    exit_leg("call", accounts, state, "EOD_EXIT")
                    sync_position_snapshot(state, strategy_id, internal_position_endpoint, live_users,vault_db)
                if is_leg_open(state.get("put", {})):
                    exit_leg("put", accounts, state, "EOD_EXIT")
                    sync_position_snapshot(state, strategy_id, internal_position_endpoint, live_users,vault_db)
                state["meta"]["selection_done"] = True
                strategy_state_changed(state_file, state)
                logger.info("EOD processing complete for %s", trade_date)
                break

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

                    entry_ok_call = bool(state.get("call")) or enter_leg(
                        "call",
                        selection["call"],
                        qty,
                        sl_multiplier,
                        accounts,
                        get_ltp_crypto,
                        state,
                    )
                    entry_ok_put = bool(state.get("put")) or enter_leg(
                        "put",
                        selection["put"],
                        qty,
                        sl_multiplier,
                        accounts,
                        get_ltp_crypto,
                        state,
                    )

                    state["meta"] = {
                        "selection_done": bool(entry_ok_call and entry_ok_put),
                        "expiry": expiry,
                        "selection": selection,
                        "selection_time": now.strftime("%Y-%m-%d %H:%M:%S"),
                    }
                    logger.info(
                        "Daily strikes selected: ATM=%.2f step=%.2f call=%s(%.2f) put=%s(%.2f)",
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
                    mark_stoploss_hit(side, accounts, state, current_price)
                    strategy_state_changed(state_file, state)
                    sync_position_snapshot(state, strategy_id, internal_position_endpoint, live_users,vault_db)
                    continue

                if leg.get("reentry_pending"):
                    if maybe_reenter_leg(side, accounts, qty, sl_multiplier, get_ltp_crypto, state,max_re_entries):
                        strategy_state_changed(state_file, state)
                        sync_position_snapshot(state, strategy_id, internal_position_endpoint, live_users,vault_db)

            tm.sleep(poll_interval)
    except Exception as exc:
        logger.exception("Strategy failed: %s", exc)

    logger.info("--- STRATEGY STOPPED ---")
