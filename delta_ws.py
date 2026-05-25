import websocket
import json
from datetime import datetime, timedelta
import threading
import pandas as pd
import pytz
from zoneinfo import ZoneInfo
import requests
import time

# production websocket base url
WEBSOCKET_URL = "wss://socket.india.delta.exchange"
PING_INTERVAL_SECONDS = 20
PING_TIMEOUT_SECONDS = 10
STALE_FEED_SECONDS = 45
RECONNECT_DELAY_SECONDS = 3

delta_rest = None
lock = threading.Lock()
ws_lock = threading.Lock()
ltp_store = {}
candle_store = {}
last_candle_tm = {}
subscription_state = {}
ws = None
ws_thread = None
watchdog_thread = None
ws_connected = False
last_message_at = None
last_connect_attempt_at = None

# ================= REST INJECTION =================

def set_delta_rest(delta):
    global delta_rest
    delta_rest = delta

def on_error(ws, error):
    print(f"Socket Error: {error}")

def on_close(ws, close_status_code, close_msg):
    global ws_connected
    ws_connected = False
    print(f"Socket closed with status: {close_status_code} and message: {close_msg}")

def on_open(ws):
    global ws_connected, last_message_at
    ws_connected = True
    last_message_at = time.time()
    print("Socket opened")
    _resubscribe_all(ws)

def subscribe(ws, channel, symbols):
    payload = {
        "type": "subscribe",
        "payload": {
            "channels": [
                {
                    "name": channel,
                    "symbols": symbols
                }
            ]
        }
    }
    ws.send(json.dumps(payload))


def on_message(ws, message):
    # print json response
    global ltp_store, last_candle_tm, last_message_at
    last_message_at = time.time()
    try:
        msg = json.loads(message)
        if 'candle_start_time' in msg:
            sym = msg['symbol']
            if sym not in last_candle_tm.keys():
                last_candle_tm[sym] = msg
            
            else:
                if msg['candle_start_time'] > last_candle_tm[sym]['candle_start_time']:
                    #print(f"[{sym}] CLOSED CANDLE:", last_candle_tm[sym])
                    last_candle_tm[sym] = msg
                    new_candle = create_new_row(msg)
                    concat_candle(sym, new_candle)
                
        else:
            symbol = msg['symbol']
            
            bid = msg['quotes']['best_bid']
            ask = msg['quotes']['best_ask']
            if symbol in ['BTCUSD','ETHUSD','SOLUSD']:
                mark_price = msg['spot_price']
            else:
                mark_price = msg['mark_price']
                
            ltp_store[symbol] = {'mark_price':mark_price,
                                 'bid':bid,
                                 'ask':ask}
            
    except Exception as e:
        pass

def start_socket():
    global ws, last_connect_attempt_at, ws_connected
    while True:
        socket_app = None
        try:
            last_connect_attempt_at = time.time()
            socket_app = websocket.WebSocketApp(
                WEBSOCKET_URL,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
            )
            socket_app.on_open = on_open
            with ws_lock:
                ws = socket_app

            socket_app.run_forever(
                ping_interval=PING_INTERVAL_SECONDS,
                ping_timeout=PING_TIMEOUT_SECONDS,
            )
        except Exception as exc:
            print(f"Socket runner crashed: {exc}")
        finally:
            ws_connected = False
            with ws_lock:
                if ws is socket_app:
                    ws = None

        print(f"Reconnecting websocket in {RECONNECT_DELAY_SECONDS}s")
        time.sleep(RECONNECT_DELAY_SECONDS)

def connect_ws():
    global ws_thread, watchdog_thread
    with ws_lock:
        if not watchdog_thread or not watchdog_thread.is_alive():
            watchdog_thread = threading.Thread(target=watchdog_loop, args=(), daemon=True)
            watchdog_thread.start()

        if ws_thread and ws_thread.is_alive():
            return

        ws_thread = threading.Thread(target=start_socket, args=(), daemon=True)
        ws_thread.start()


def create_new_row(data):
    new_row = {
        "datetime": pd.to_datetime(data["candle_start_time"], unit="us", utc=True).tz_convert("Asia/Kolkata"),
        "open": data["open"],
        "high": data["high"],
        "low": data["low"],
        "close": data["close"],
        "volume": data["volume"]
    }

    return new_row

def concat_candle(symbol,new_candle):
    df = candle_store.get(symbol)
    if df is None:
        return
    dt = new_candle['datetime']
    if not (df["datetime"] == dt).any():
        df.loc[len(df)] = [dt, new_candle["open"], new_candle["high"], new_candle["low"], new_candle["close"], new_candle["volume"]]    

    df.sort_index(inplace=True)
    

def get_history(symbol,timeframe):

    # st=datetime.strptime(f"{year}-02-03 00:00:00", '%Y-%m-%d %H:%M:%S')
    # ed=st+(timedelta(days=2)-timedelta(days=0,hours=0,minutes=1))

    to_date = datetime.now()
    from_date = to_date - timedelta(days = 20)

    kolkata_tz = pytz.timezone('Asia/Kolkata')
            

    st_ist = kolkata_tz.localize(from_date)
    ed_ist = kolkata_tz.localize(to_date)
    
    st_unix = int(pd.Timestamp(st_ist).timestamp())
    ed_unix = int(pd.Timestamp(ed_ist).timestamp())
            
    headers = {
    'Accept': 'application/json'
    }

    r = requests.get('https://api.india.delta.exchange/v2/history/candles', params={
    'resolution': f'{timeframe}m',  'symbol': symbol,  'start': str(st_unix),  'end': str(ed_unix)
    }, headers = headers)

    res = r.json()
    if res['result'] != []:
        df = pd.DataFrame(res['result'])
        df['datetime'] = pd.to_datetime(df['time'], unit='s', utc=True).dt.tz_convert('Asia/Kolkata')
        
        df = df.sort_values(by='datetime', ascending=True).reset_index()
    
    
        if datetime.now(ZoneInfo("Asia/Kolkata")) < (df['datetime'].iloc[-1] +timedelta(minutes = timeframe)):
            df = df[:-1]

        df = df[~df.index.duplicated(keep='last')]
        filtered_df = df.filter(['datetime','open','high','low','close','volume'])
        
        return filtered_df
    
    else:
        print("No history found")
        df = pd.DataFrame()
        return df


def _send_subscription(symbol):
    config = subscription_state.get(symbol)
    if not config:
        return

    current_ws = ws
    if current_ws is None or not ws_connected:
        return

    ticker_symbol = f"MARK:{symbol}" if config["spot"] else symbol
    subscribe(current_ws, "v2/ticker", [ticker_symbol])

    if config["historical"]:
        subscribe(current_ws, "candlestick_1m", [symbol])


def _resubscribe_all(_current_ws):
    with lock:
        symbols = list(subscription_state.keys())

    for symbol in symbols:
        try:
            _send_subscription(symbol)
            print(f"Re-subscribed: {symbol}")
        except Exception as exc:
            print(f"Failed to re-subscribe {symbol}: {exc}")


def ensure_connection():
    connect_ws()
    if ws_connected:
        return

    now = time.time()
    if last_connect_attempt_at and (now - last_connect_attempt_at) < RECONNECT_DELAY_SECONDS:
        return

    print("Websocket appears disconnected; reconnect loop is active")


def watchdog_loop():
    while True:
        time.sleep(5)
        if not subscription_state:
            continue

        ensure_connection()

        if not ws_connected or last_message_at is None:
            continue

        if (time.time() - last_message_at) > STALE_FEED_SECONDS:
            print("Websocket feed is stale; forcing reconnect")
            current_ws = ws
            if current_ws is not None:
                try:
                    current_ws.close()
                except Exception:
                    pass

    
def subscribe_data(symbol, timeframe=1, historical=False,spot = False):
    
    with lock:
        prior_config = subscription_state.get(symbol)
        wants_history = historical or (prior_config or {}).get("historical", False)
        subscription_state[symbol] = {
            "timeframe": timeframe,
            "historical": wants_history,
            "spot": spot,
        }
        if historical:
            if symbol not in candle_store or candle_store[symbol].empty:
                candle_store[symbol] = pd.DataFrame(
                    columns=['datetime','open','high','low','close','volume']
                )
                candle_store[symbol] = get_history(symbol, timeframe)

    ensure_connection()

    try:
        _send_subscription(symbol)
        print(f"Subscribed: {symbol} | historical={historical}")
    except Exception as exc:
        print(f"Deferred subscription for {symbol}: {exc}")

def get_ltp(symbol):
    ensure_connection()
    return ltp_store.get(symbol)

def get_candles(symbol):
    return candle_store.get(symbol)

  
