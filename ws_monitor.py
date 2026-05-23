"""
╔══════════════════════════════════════════════════════════╗
║   WS_MONITOR.PY — единый монитор orderflow               ║
║                                                          ║
║  Три потока в одном процессе:                            ║
║                                                          ║
║  1. WebSocket (real-time)                                ║
║     Подписка на тикеры топ-N монет Bybit                 ║
║     Детектирует PUMP/DUMP по изменению цены + объёму     ║
║                                                          ║
║  2. Polling (каждые 5 мин)                               ║
║     OI delta — новые деньги входят или выходят           ║
║     Funding rate — перекос лонг/шорт                     ║
║     Liquidations — охота за стопами                      ║
║     Long/Short ratio — настроение толпы                  ║
║     Детектирует ACCUMULATION / DISTRIBUTION /            ║
║     SHORT_SQUEEZE / LONG_SQUEEZE                         ║
║                                                          ║
║  3. Tracker (каждые 60 сек)                              ║
║     Проверяет TP/SL открытых сделок                      ║
║     Закрывает по результату                              ║
║     Шлёт уведомление в Telegram                          ║
║                                                          ║
║  Запуск:                                                 ║
║    python ws_monitor.py              # демон             ║
║    python ws_monitor.py --once       # один polling цикл ║
║    python ws_monitor.py --demo       # тест без сети     ║
║    python ws_monitor.py --status     # статус сделок     ║
║    python ws_monitor.py --symbols 100 # топ-100 монет    ║
╚══════════════════════════════════════════════════════════╝
"""

import sys
import json
import time
import logging
import argparse
import threading
import sqlite3
from collections import deque
from datetime import datetime, timezone, timedelta
from pathlib import Path

import requests
import websocket

sys.path.insert(0, str(Path(__file__).parent))

# ─────────────────────────────────────────────
#  КОНФИГ
# ─────────────────────────────────────────────

CFG = {
    # Монеты
    "top_symbols_ws":       550,   # WebSocket — топ монет
    "top_symbols_polling":  550,   # Polling — топ монет (Bybit + Binance)

    # WebSocket PUMP/DUMP пороги
    "pump_pct_1m":    3.0,
    "pump_pct_3m":    5.0,
    "pump_pct_5m":    7.0,
    "dump_pct_1m":   -3.0,
    "dump_pct_3m":   -5.0,
    "dump_pct_5m":   -7.0,
    "volume_confirm_mult": 2.0,
    "signal_cooldown_min": 15,

    # Polling OI/Funding пороги
    "oi_change_strong":    4.0,
    "oi_change_extreme":   8.0,
    "price_change_strong": 3.0,
    "funding_extreme":     0.05,
    "funding_strong":      0.02,
    "liq_large_usdt":      500_000,
    "oi_interval":        "15min",
    "oi_lookback":         8,

    # Polling интервал
    "polling_interval_min": 5,

    # Tracker интервал
    "tracker_interval_sec": 60,

    # Трейлинг стоп
    "trailing_activation_pct": 1.5,  # активируется при +1.5% прибыли
    "trailing_distance_pct":   1.0,  # дистанция трейлинга от текущей цены %
    "trailing_step_pct":       0.3,  # минимальный шаг передвижки стопа %

    # Торговля
    "min_score_ws_trade":       2,
    "min_score_polling_trade":  3,
    "max_open_trades":         10,
    "default_sl_pct":           2.0,
    "default_rr":               2.0,
    "deposit_usdt":         145_000,
    "risk_per_trade_pct":       0.3,

    # WebSocket
    "ws_url":        "wss://stream.bybit.com/v5/public/linear",
    "ws_batch_size":  10,
    "ping_interval":  20,

    # Telegram
    "telegram_token":   "YOUR_TELEGRAM_TOKEN",
    "telegram_chat_id": "YOUR_CHAT_ID",

    # БД
    "db_path": "trading.db",

    # Лог
    "log_file":  "ws_monitor.log",
    "log_level": "INFO",
}

BYBIT_API   = "https://api.bybit.com"
BINANCE_API = "https://fapi.binance.com/fapi/v1"


# ─────────────────────────────────────────────
#  БД
# ─────────────────────────────────────────────

def init_db(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS oi_signals (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol        TEXT NOT NULL,
            signal_time   TEXT NOT NULL,
            event_type    TEXT NOT NULL,
            direction     TEXT NOT NULL,
            score         INTEGER NOT NULL,
            price         REAL,
            oi_change_pct REAL,
            funding_rate  REAL,
            volume_ratio  REAL,
            liq_usdt      REAL,
            reasoning     TEXT,
            status        TEXT DEFAULT 'new'
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS oi_trades (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            signal_id   INTEGER,
            symbol      TEXT NOT NULL,
            direction   TEXT NOT NULL,
            entry_price REAL,
            stop_loss   REAL,
            take_profit REAL,
            entry_time  TEXT,
            exit_time   TEXT,
            exit_price  REAL,
            exit_reason TEXT,
            pnl_pct     REAL,
            pnl_r       REAL,
            status      TEXT DEFAULT 'open',
            source      TEXT DEFAULT 'ws',
            FOREIGN KEY (signal_id) REFERENCES oi_signals(id)
        )
    """)
    conn.commit()
    return conn


# ─────────────────────────────────────────────
#  TELEGRAM
# ─────────────────────────────────────────────

def send_telegram(token: str, chat_id: str, text: str) -> bool:
    if not token or not chat_id:
        return False
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": text, "parse_mode": "HTML"},
            timeout=10,
        )
        return r.status_code == 200
    except Exception:
        return False


def fmt_signal_alert(sig: dict, trade_id: int | None) -> str:
    icons = {
        "PUMP":          "🚀",
        "DUMP":          "💣",
        "ACCUMULATION":  "🐋",
        "DISTRIBUTION":  "🔴",
        "SHORT_SQUEEZE": "💥",
        "LONG_SQUEEZE":  "📉",
    }
    max_score = 3 if sig.get("source") == "ws" else 8
    icon  = icons.get(sig.get("event_type", sig.get("type", "")), "📊")
    etype = sig.get("event_type", sig.get("type", ""))
    dir_t = "LONG ↑" if sig["direction"] == "long" else "SHORT ↓"
    score = sig["score"]
    stars = "⭐" * min(score, max_score) + "☆" * max(0, max_score - score)

    details = sig.get("detail", sig.get("signals", []))
    detail_text = "\n".join(f"  ✅ {d}" for d in details[:4])

    chg   = sig.get("chg_pct", sig.get("oi_change_pct", 0))
    window = sig.get("window", "1ч")

    text = (
        f"{icon} <b>{etype}</b>  {dir_t}\n\n"
        f"<b>{sig['symbol']}</b>\n"
        f"Цена:     <code>{sig['price']}</code>\n"
        f"Движение: <b>{chg:+.2f}%</b> за {window}\n\n"
        f"{detail_text}\n\n"
        f"Скор: {stars} ({score}/{max_score})"
    )
    if trade_id:
        text += f"\n📋 Сделка #{trade_id} [paper]"
    return text


def fmt_trade_closed(trade: dict, pnl_pct: float,
                      pnl_r: float, reason: str) -> str:
    icons = {"target_hit": "🎯", "stop_hit": "🛑", "expired": "⏰"}
    icon  = icons.get(reason, "📌")
    color = "🟢" if pnl_pct >= 0 else "🔴"
    sign  = "+" if pnl_pct >= 0 else ""
    return (
        f"{icon} {color} <b>{reason.upper()}</b>\n\n"
        f"<b>{trade['symbol']}</b> "
        f"{'↑' if trade['direction']=='long' else '↓'} [{trade.get('source','ws').upper()}]\n"
        f"Вход:  <code>{trade['entry_price']}</code>\n"
        f"Выход: <code>{trade['exit_price']}</code>\n"
        f"P&L:   <b>{sign}{pnl_pct:.2f}%</b> ({sign}{pnl_r:.2f}R)\n"
        f"📋 paper"
    )


# ─────────────────────────────────────────────
#  ТОРГОВЛЯ
# ─────────────────────────────────────────────

def open_trade(conn: sqlite3.Connection, sig: dict,
               cfg: dict, source: str = "ws") -> int | None:
    price = float(sig.get("price") or 0)
    if not price:
        return None

    sl_pct    = cfg["default_sl_pct"] / 100
    rr        = cfg["default_rr"]
    direction = sig["direction"]

    if direction == "long":
        sl = round(price * (1 - sl_pct), 8)
        tp = round(price * (1 + sl_pct * rr), 8)
    else:
        sl = round(price * (1 + sl_pct), 8)
        tp = round(price * (1 - sl_pct * rr), 8)

    open_count = conn.execute(
        "SELECT COUNT(*) FROM oi_trades WHERE status='open'"
    ).fetchone()[0]
    if open_count >= cfg["max_open_trades"]:
        return None

    existing = conn.execute(
        "SELECT id FROM oi_trades WHERE symbol=? AND status='open'",
        (sig["symbol"],)
    ).fetchone()
    if existing:
        return None

    etype     = sig.get("event_type", sig.get("type", "UNKNOWN"))
    reasoning = "\n".join(sig.get("detail", sig.get("signals", [])))
    chg       = float(sig.get("chg_pct", sig.get("oi_change_pct", 0)))
    fund      = float(sig.get("funding_rate", 0))
    vol_r     = float(sig.get("vol_ratio", sig.get("volume_ratio", 1.0)))
    liq       = float(sig.get("liq_usdt", 0))

    signal_id = conn.execute("""
        INSERT INTO oi_signals
            (symbol, signal_time, event_type, direction, score,
             price, oi_change_pct, funding_rate, volume_ratio,
             liq_usdt, reasoning, status)
        VALUES (?,datetime('now'),?,?,?,?,?,?,?,?,?,'traded')
    """, (sig["symbol"], etype, direction, sig["score"],
          price, chg, fund, vol_r, liq, reasoning)
    ).lastrowid

    trade_id = conn.execute("""
        INSERT INTO oi_trades
            (signal_id, symbol, direction, entry_price,
             stop_loss, take_profit, entry_time, status, source)
        VALUES (?,?,?,?,?,?,datetime('now'),'open',?)
    """, (signal_id, sig["symbol"], direction, price, sl, tp, source)
    ).lastrowid

    conn.commit()
    return trade_id


# ─────────────────────────────────────────────
#  ПОТОК 1: WEBSOCKET (PUMP/DUMP)
# ─────────────────────────────────────────────

class PriceBuffer:
    def __init__(self, window_minutes=10):
        self._data:    dict[str, deque] = {}
        self._window  = window_minutes * 60
        self._avg_vol: dict[str, float] = {}
        self._lock    = threading.Lock()

    def update(self, symbol: str, price: float, volume: float):
        now = time.time()
        with self._lock:
            if symbol not in self._data:
                self._data[symbol] = deque()
            self._data[symbol].append((now, price, volume))
            cutoff = now - self._window
            while self._data[symbol] and self._data[symbol][0][0] < cutoff:
                self._data[symbol].popleft()
            vols = [v for _, _, v in self._data[symbol]]
            if vols:
                self._avg_vol[symbol] = sum(vols) / len(vols)

    def get_change(self, symbol: str,
                   seconds: int) -> tuple[float, float] | None:
        now = time.time()
        with self._lock:
            if symbol not in self._data or len(self._data[symbol]) < 2:
                return None
            data   = self._data[symbol]
            cutoff = now - seconds
            old_price = None
            for ts, price, _ in data:
                if ts >= cutoff:
                    old_price = price
                    break
            if old_price is None:
                return None
            cur  = data[-1][1]
            chg  = (cur - old_price) / old_price * 100
            rvol = sum(v for ts, _, v in data if ts >= cutoff)
            avg  = self._avg_vol.get(symbol, 1)
            return round(chg, 3), round(rvol / avg if avg > 0 else 1.0, 2)

    def get_price(self, symbol: str) -> float | None:
        with self._lock:
            if symbol not in self._data or not self._data[symbol]:
                return None
            return self._data[symbol][-1][1]

    def symbols(self) -> list[str]:
        with self._lock:
            return list(self._data.keys())


class WSThread(threading.Thread):
    def __init__(self, symbols: list[str], buffer: PriceBuffer,
                 on_signal, cfg: dict, logger: logging.Logger):
        super().__init__(daemon=True, name="ws-thread")
        self.symbols   = symbols
        self.buffer    = buffer
        self.on_signal = on_signal
        self.cfg       = cfg
        self.logger    = logger
        self._running  = False
        self._cooldowns: dict[str, float] = {}
        self._cd_lock  = threading.Lock()

    def _in_cooldown(self, symbol: str) -> bool:
        now = time.time()
        with self._cd_lock:
            return (now - self._cooldowns.get(symbol, 0)) < \
                   self.cfg["signal_cooldown_min"] * 60

    def _set_cooldown(self, symbol: str):
        with self._cd_lock:
            self._cooldowns[symbol] = time.time()

    def _check(self, symbol: str,
               current_price: float = None) -> dict | None:
        if self._in_cooldown(symbol):
            return None
        cfg     = self.cfg
        windows = [
            (60,  cfg["pump_pct_1m"], cfg["dump_pct_1m"], "1м"),
            (180, cfg["pump_pct_3m"], cfg["dump_pct_3m"], "3м"),
            (300, cfg["pump_pct_5m"], cfg["dump_pct_5m"], "5м"),
        ]
        for sec, pump_th, dump_th, label in windows:
            result = self.buffer.get_change(symbol, sec)
            if not result:
                continue
            chg, vol_r = result
            etype = direction = None
            if chg >= pump_th:
                etype, direction = "PUMP", "long"
            elif chg <= dump_th:
                etype, direction = "DUMP", "short"
            if not etype:
                continue

            score  = 1
            detail = [f"Цена {chg:+.2f}% за {label}"]
            if vol_r >= cfg["volume_confirm_mult"]:
                score += 1
                detail.append(f"Объём {vol_r:.1f}x среднего ✅")
            else:
                detail.append(f"Объём {vol_r:.1f}x (слабый)")

            long_r = self.buffer.get_change(symbol, 300)
            if long_r:
                lchg, _ = long_r
                if (direction=="long" and lchg>0) or (direction=="short" and lchg<0):
                    score += 1
                    detail.append(f"Тренд подтверждён 5м: {lchg:+.1f}%")

            self._set_cooldown(symbol)
            price = self.buffer.get_price(symbol) or current_price
            return {
                "symbol":    symbol,
                "type":      etype,
                "event_type": etype,
                "direction": direction,
                "score":     score,
                "chg_pct":   chg,
                "window":    label,
                "vol_ratio": vol_r,
                "price":     price,
                "detail":    detail,
                "source":    "ws",
            }
        return None

    def _on_message(self, ws, message):
        try:
            data = json.loads(message)
            if "topic" not in data:
                return
            topic  = data["topic"]
            if not topic.startswith("tickers."):
                return
            symbol = topic.split(".")[1]
            tick   = data.get("data", {})
            price  = float(tick.get("lastPrice", 0) or 0)
            vol    = float(tick.get("volume24h", 0) or 0)
            if price <= 0:
                return
            self.buffer.update(symbol, price, vol)
            sig = self._check(symbol, price)
            if sig:
                self.on_signal(sig)
        except Exception as e:
            self.logger.debug(f"WS msg error: {e}")

    def _on_open(self, ws):
        self.logger.info(
            f"WebSocket подключён, подписка на {len(self.symbols)} монет...")
        batch = self.cfg["ws_batch_size"]
        for i in range(0, len(self.symbols), batch):
            chunk = self.symbols[i:i+batch]
            ws.send(json.dumps({
                "op":   "subscribe",
                "args": [f"tickers.{s}" for s in chunk],
            }))
            time.sleep(0.05)
        self.logger.info("WebSocket подписка готова ✓")

    def _on_close(self, ws, *args):
        self.logger.info("WebSocket закрыт")
        if self._running:
            time.sleep(5)
            self._connect()

    def _on_error(self, ws, error):
        self.logger.warning(f"WebSocket error: {error}")

    def _ping_loop(self):
        while self._running:
            time.sleep(self.cfg["ping_interval"])
            try:
                if self._ws:
                    self._ws.send(json.dumps({"op": "ping"}))
            except Exception:
                pass

    def _connect(self):
        self._ws = websocket.WebSocketApp(
            self.cfg["ws_url"],
            on_message=self._on_message,
            on_error=self._on_error,
            on_close=self._on_close,
            on_open=self._on_open,
        )
        self._ws.run_forever()

    def run(self):
        self._running = True
        threading.Thread(target=self._ping_loop, daemon=True).start()
        self._connect()

    def stop(self):
        self._running = False
        if hasattr(self, '_ws') and self._ws:
            self._ws.close()


# ─────────────────────────────────────────────
#  ПОТОК 2: POLLING (OI/FUNDING/LIQUIDATIONS)
# ─────────────────────────────────────────────

def _get_symbols_bybit(n: int) -> list[str]:
    try:
        r = requests.get(f"{BYBIT_API}/v5/market/tickers",
            params={"category": "linear"}, timeout=10)
        if r.status_code == 200 and r.json().get("retCode") == 0:
            t = r.json()["result"]["list"]
            usdt = [x for x in t if x["symbol"].endswith("USDT")
                    and float(x.get("turnover24h", 0)) > 0]
            usdt.sort(key=lambda x: float(x.get("turnover24h", 0)), reverse=True)
            return [x["symbol"] for x in usdt[:n]]
    except Exception:
        pass
    return []


def _get_symbols_binance(n: int) -> list[str]:
    try:
        r = requests.get(f"{BINANCE_API}/ticker/24hr", timeout=10)
        if r.status_code == 200:
            t = [x for x in r.json()
                 if x["symbol"].endswith("USDT")
                 and not x["symbol"].startswith("1000000")]
            t.sort(key=lambda x: float(x.get("quoteVolume", 0)), reverse=True)
            return [x["symbol"] for x in t[:n]]
    except Exception:
        pass
    return []


def _analyze_oi(symbol: str, cfg: dict) -> dict | None:
    """Анализирует OI/funding/liquidations для одной монеты."""
    # Ticker
    try:
        r = requests.get(f"{BYBIT_API}/v5/market/tickers",
            params={"category": "linear", "symbol": symbol}, timeout=8)
        if r.status_code != 200 or r.json().get("retCode") != 0:
            return None
        t = r.json()["result"]["list"][0]
        price   = float(t.get("lastPrice", 0))
        chg24h  = float(t.get("price24hPcnt", 0)) * 100
        funding = float(t.get("fundingRate", 0)) * 100
        if price <= 0:
            return None
    except Exception:
        return None

    # OI история
    try:
        r = requests.get(f"{BYBIT_API}/v5/market/open-interest",
            params={"category": "linear", "symbol": symbol,
                    "intervalTime": cfg["oi_interval"],
                    "limit": cfg["oi_lookback"]}, timeout=8)
        if r.status_code != 200 or r.json().get("retCode") != 0:
            return None
        oi_hist = r.json()["result"]["list"]
        if len(oi_hist) < 3:
            return None
        oi_now  = float(oi_hist[0]["openInterest"])
        oi_1h   = float(oi_hist[3]["openInterest"]) if len(oi_hist) > 3 else oi_now
        oi_2h   = float(oi_hist[-1]["openInterest"])
        oi_15m  = (oi_now - float(oi_hist[1]["openInterest"])) / \
                   float(oi_hist[1]["openInterest"] or 1) * 100
        oi_1h_chg = (oi_now - oi_1h) / (oi_1h or 1) * 100
        oi_2h_chg = (oi_now - oi_2h) / (oi_2h or 1) * 100
    except Exception:
        return None

    # Ликвидации
    liq_long = liq_short = 0
    try:
        r = requests.get(f"{BYBIT_API}/v5/market/liquidation",
            params={"category": "linear", "symbol": symbol, "limit": 30},
            timeout=8)
        if r.status_code == 200 and r.json().get("retCode") == 0:
            for l in r.json()["result"]["list"]:
                sz = float(l.get("size", 0)) * price
                if l.get("side") == "Buy":
                    liq_long += sz
                else:
                    liq_short += sz
    except Exception:
        pass

    # Long/Short ratio (Binance)
    ls_ratio = None
    try:
        r = requests.get(f"{BINANCE_API}/globalLongShortAccountRatio",
            params={"symbol": symbol, "period": "15m", "limit": 1},
            timeout=8)
        if r.status_code == 200 and r.json():
            d = r.json()[0]
            ls_ratio = {
                "long_pct":  float(d.get("longAccount", 0)) * 100,
                "short_pct": float(d.get("shortAccount", 0)) * 100,
            }
    except Exception:
        pass

    # Строим сигналы
    bull, bear = [], []
    th = cfg

    if abs(oi_15m) > th["oi_change_strong"]:
        if oi_15m > 0:
            bull.append(f"OI+{oi_15m:.1f}%/15м (новые деньги входят)")
        else:
            bear.append(f"OI{oi_15m:.1f}%/15м (позиции закрываются)")

    if oi_2h_chg > th["oi_change_strong"] * 1.5:
        bull.append(f"OI+{oi_2h_chg:.1f}%/2ч (устойчивое накопление)")
    elif oi_2h_chg < -th["oi_change_strong"] * 1.5:
        bear.append(f"OI{oi_2h_chg:.1f}%/2ч (устойчивый выход)")

    if abs(funding) > th["funding_extreme"]:
        if funding < 0:
            bull.append(f"Funding={funding:.4f}% (шорты переплачивают)")
        else:
            bear.append(f"Funding=+{funding:.4f}% (лонги переплачивают)")
    elif abs(funding) > th["funding_strong"]:
        if funding < 0:
            bull.append(f"Funding={funding:.4f}% (перевес шортов)")
        else:
            bear.append(f"Funding=+{funding:.4f}% (рынок перекуплен)")

    if oi_1h_chg > th["oi_change_strong"] and abs(chg24h) < 1.0:
        bull.append(f"OI+{oi_1h_chg:.1f}%/1ч + цена flat → поглощение 🐋")

    if oi_1h_chg < -th["oi_change_strong"] and chg24h > th["price_change_strong"]:
        bear.append(f"OI{oi_1h_chg:.1f}% при росте +{chg24h:.1f}% → выход умных")

    if liq_short > th["liq_large_usdt"]:
        bull.append(f"Ликвидации шортов ${liq_short/1e3:.0f}K → squeeze 💥")

    if liq_long > th["liq_large_usdt"]:
        bear.append(f"Ликвидации лонгов ${liq_long/1e3:.0f}K → squeeze 📉")

    if ls_ratio:
        if ls_ratio["long_pct"] < 35:
            bull.append(
                f"L/S={ls_ratio['long_pct']:.0f}%/{ls_ratio['short_pct']:.0f}% "
                f"(шортов много → потенц. squeeze)")
        elif ls_ratio["long_pct"] > 70:
            bear.append(
                f"L/S={ls_ratio['long_pct']:.0f}%/{ls_ratio['short_pct']:.0f}% "
                f"(все в лонге → опасно)")

    bull_sc = len(bull)
    bear_sc = len(bear)
    if bull_sc == 0 and bear_sc == 0:
        return None

    if bull_sc >= bear_sc:
        direction, score, signals = "long",  bull_sc, bull
    else:
        direction, score, signals = "short", bear_sc, bear

    # Тип события
    if direction == "long":
        if liq_short > th["liq_large_usdt"]:
            etype = "SHORT_SQUEEZE"
        elif oi_15m > th["oi_change_extreme"] and chg24h > th["price_change_strong"]:
            etype = "PUMP"
        elif oi_1h_chg > th["oi_change_strong"] and abs(chg24h) < 2.0:
            etype = "ACCUMULATION"
        else:
            etype = "ACCUMULATION"
    else:
        if liq_long > th["liq_large_usdt"]:
            etype = "LONG_SQUEEZE"
        elif oi_1h_chg < -th["oi_change_extreme"] and chg24h < -th["price_change_strong"]:
            etype = "DUMP"
        elif oi_1h_chg < -th["oi_change_strong"] and chg24h > 1.5:
            etype = "DISTRIBUTION"
        else:
            etype = "DISTRIBUTION"

    return {
        "symbol":       symbol,
        "event_type":   etype,
        "direction":    direction,
        "score":        score,
        "price":        price,
        "chg_pct":      round(oi_1h_chg, 2),
        "oi_change_pct": round(oi_1h_chg, 2),
        "funding_rate": round(funding, 4),
        "vol_ratio":    1.0,
        "volume_ratio": 1.0,
        "liq_usdt":     round(liq_long + liq_short, 0),
        "signals":      signals,
        "detail":       signals,
        "window":       "1ч",
        "source":       "polling",
    }


class PollingThread(threading.Thread):
    def __init__(self, on_signal, cfg: dict, logger: logging.Logger):
        super().__init__(daemon=True, name="polling-thread")
        self.on_signal = on_signal
        self.cfg       = cfg
        self.logger    = logger
        self._running  = False
        self._cooldowns: dict[str, float] = {}
        self._cd_lock  = threading.Lock()

    def _in_cooldown(self, symbol: str) -> bool:
        now = time.time()
        with self._cd_lock:
            return (now - self._cooldowns.get(symbol, 0)) < \
                   self.cfg["signal_cooldown_min"] * 60

    def _set_cooldown(self, symbol: str):
        with self._cd_lock:
            self._cooldowns[symbol] = time.time()

    def _scan(self):
        self.logger.info("Polling: запуск OI сканирования...")
        n  = self.cfg["top_symbols_polling"] // 2
        b  = set(_get_symbols_bybit(n))
        bn = set(_get_symbols_binance(n))
        symbols = list(b | bn)
        self.logger.info(f"Polling: {len(symbols)} монет")

        found = 0
        for sym in symbols:
            if not self._running:
                break
            if self._in_cooldown(sym):
                continue
            try:
                sig = _analyze_oi(sym, self.cfg)
                time.sleep(0.12)
                if sig and sig["score"] >= self.cfg.get("min_score_polling_trade", 3):
                    self._set_cooldown(sym)
                    self.on_signal(sig)
                    found += 1
            except Exception as e:
                self.logger.warning(f"Polling {sym}: {e}")

        self.logger.info(f"Polling: завершён, сигналов={found}")

    def run(self):
        self._running = True
        while self._running:
            try:
                self._scan()
            except Exception as e:
                self.logger.error(f"Polling error: {e}")
            if self._running:
                time.sleep(self.cfg["polling_interval_min"] * 60)

    def stop(self):
        self._running = False


# ─────────────────────────────────────────────
#  ПОТОК 3: ТРЕКЕР TP/SL
# ─────────────────────────────────────────────

class TrackerThread(threading.Thread):
    def __init__(self, conn: sqlite3.Connection,
                 cfg: dict, logger: logging.Logger,
                 on_closed):
        super().__init__(daemon=True, name="tracker-thread")
        self.conn      = conn
        self.cfg       = cfg
        self.logger    = logger
        self.on_closed = on_closed
        self._running  = False

    def _check_trades(self):
        trades = self.conn.execute(
            "SELECT * FROM oi_trades WHERE status='open'"
        ).fetchall()

        for trade in trades:
            trade = dict(trade)
            sym   = trade["symbol"]
            try:
                r = requests.get(f"{BYBIT_API}/v5/market/tickers",
                    params={"category": "linear", "symbol": sym}, timeout=8)
                if r.status_code != 200:
                    continue
                items = r.json()["result"]["list"]
                if not items:
                    continue
                price = float(items[0]["lastPrice"])
            except Exception:
                continue

            entry = trade["entry_price"]
            sl    = trade["stop_loss"]
            tp    = trade["take_profit"]
            dir_  = trade["direction"]
            sign  = 1 if dir_ == "long" else -1

            # ── Трейлинг стоп ────────────────────────────
            act_pct   = self.cfg.get("trailing_activation_pct", 1.5) / 100
            trail_pct = self.cfg.get("trailing_distance_pct",   1.0) / 100
            step_pct  = self.cfg.get("trailing_step_pct",        0.3) / 100
            cur_pnl   = (price - entry) / entry * sign

            if cur_pnl >= act_pct:
                if dir_ == "long":
                    new_sl = round(price * (1 - trail_pct), 8)
                    min_step = sl * (1 + step_pct)
                    if new_sl > min_step:
                        self.conn.execute(
                            "UPDATE oi_trades SET stop_loss=? WHERE id=?",
                            (new_sl, trade["id"]))
                        self.conn.commit()
                        self.logger.info(
                            f"  📈 Trailing {sym} SL {sl:.6g} → {new_sl:.6g} "+
                            f"(P&L={cur_pnl*100:+.2f}%)")
                        sl = new_sl
                        trade["stop_loss"] = sl
                else:
                    new_sl = round(price * (1 + trail_pct), 8)
                    max_step = sl * (1 - step_pct)
                    if new_sl < max_step:
                        self.conn.execute(
                            "UPDATE oi_trades SET stop_loss=? WHERE id=?",
                            (new_sl, trade["id"]))
                        self.conn.commit()
                        self.logger.info(
                            f"  📉 Trailing {sym} SL {sl:.6g} → {new_sl:.6g} "+
                            f"(P&L={cur_pnl*100:+.2f}%)")
                        sl = new_sl
                        trade["stop_loss"] = sl
            # ─────────────────────────────────────────────

            exit_price = exit_reason = None

            if dir_ == "long":
                if price <= sl:
                    exit_price, exit_reason = sl, "stop_hit"
                elif price >= tp:
                    exit_price, exit_reason = tp, "target_hit"
            else:
                if price >= sl:
                    exit_price, exit_reason = sl, "stop_hit"
                elif price <= tp:
                    exit_price, exit_reason = tp, "target_hit"

            # Таймаут 48ч
            try:
                entry_dt = datetime.fromisoformat(trade["entry_time"])
                if datetime.now() - entry_dt > timedelta(hours=48):
                    exit_price, exit_reason = price, "expired"
            except Exception:
                pass

            if exit_price and exit_reason:
                sign    = 1 if dir_ == "long" else -1
                pnl_pct = (exit_price - entry) / entry * sign * 100
                risk    = abs(entry - sl)
                pnl_r   = pnl_pct / 100 * entry / risk if risk > 0 else 0

                trade["exit_price"] = round(exit_price, 8)

                self.conn.execute("""
                    UPDATE oi_trades
                    SET exit_price=?, exit_reason=?,
                        exit_time=datetime('now'),
                        pnl_pct=?, pnl_r=?, status='closed'
                    WHERE id=?
                """, (round(exit_price, 8), exit_reason,
                      round(pnl_pct, 3), round(pnl_r, 3),
                      trade["id"]))
                self.conn.commit()

                icon = "🎯" if exit_reason=="target_hit" else "🛑" if exit_reason=="stop_hit" else "⏰"
                self.logger.info(
                    f"{icon} CLOSED #{trade['id']} {sym} "
                    f"{dir_.upper()} [{exit_reason}] "
                    f"P&L={pnl_pct:+.2f}%  R={pnl_r:+.2f}"
                )
                self.on_closed(trade, pnl_pct, pnl_r, exit_reason)

    def run(self):
        self._running = True
        while self._running:
            try:
                self._check_trades()
            except Exception as e:
                self.logger.error(f"Tracker error: {e}")
            time.sleep(self.cfg["tracker_interval_sec"])

    def stop(self):
        self._running = False


# ─────────────────────────────────────────────
#  ГЛАВНЫЙ МОНИТОР
# ─────────────────────────────────────────────

class UnifiedMonitor:

    def __init__(self, cfg: dict, logger: logging.Logger):
        self.cfg    = cfg
        self.logger = logger
        self.conn   = init_db(cfg["db_path"])
        self.buffer = PriceBuffer(window_minutes=10)
        self._stats = {
            "ws_signals": 0, "oi_signals": 0,
            "trades": 0, "closed": 0,
        }
        self._lock  = threading.Lock()

    def _on_signal(self, sig: dict):
        """Единый обработчик сигналов от WS и Polling."""
        source = sig.get("source", "ws")
        icon   = "🚀" if sig.get("event_type","") in ("PUMP","SHORT_SQUEEZE") else \
                 "💣" if sig.get("event_type","") in ("DUMP","LONG_SQUEEZE") else "🐋"

        self.logger.info(
            f"{icon} [{source.upper()}] "
            f"{sig.get('event_type','')} {sig['symbol']} "
            f"{sig['direction'].upper()}  "
            f"score={sig['score']}  "
            f"chg={sig.get('chg_pct', sig.get('oi_change_pct',0)):+.1f}%"
        )

        with self._lock:
            if source == "ws":
                self._stats["ws_signals"] += 1
                min_score = self.cfg["min_score_ws_trade"]
            else:
                self._stats["oi_signals"] += 1
                min_score = self.cfg["min_score_polling_trade"]

        trade_id = None
        if sig["score"] >= min_score:
            trade_id = open_trade(self.conn, sig, self.cfg, source)
            if trade_id:
                with self._lock:
                    self._stats["trades"] += 1
                self.logger.info(
                    f"  📋 Сделка #{trade_id}: {sig['symbol']} "
                    f"{sig['direction'].upper()} @ {sig['price']}"
                )
            else:
                open_n = self.conn.execute(
                    "SELECT COUNT(*) FROM oi_trades WHERE status='open'"
                ).fetchone()[0]
                exist = self.conn.execute(
                    "SELECT id FROM oi_trades WHERE symbol=? AND status='open'",
                    (sig["symbol"],)
                ).fetchone()
                self.logger.info(
                    f"  ⚠ Сделка НЕ открыта: price={sig.get('price')} "
                    f"open={open_n}/{self.cfg['max_open_trades']} "
                    f"exist={exist is not None}"
                )
        else:
            self.logger.info(
                f"  ⚠ score={sig['score']} < min={min_score} — пропущено"
            )

        # Telegram
        text = fmt_signal_alert(sig, trade_id)
        send_telegram(
            self.cfg["telegram_token"],
            self.cfg["telegram_chat_id"],
            text,
        )

    def _on_closed(self, trade: dict, pnl_pct: float,
                    pnl_r: float, reason: str):
        """Вызывается трекером при закрытии сделки."""
        with self._lock:
            self._stats["closed"] += 1
        text = fmt_trade_closed(trade, pnl_pct, pnl_r, reason)
        send_telegram(
            self.cfg["telegram_token"],
            self.cfg["telegram_chat_id"],
            text,
        )

    def start(self, ws_symbols: list[str]):
        cfg = self.cfg

        # Поток 1: WebSocket
        self._ws_thread = WSThread(
            symbols   = ws_symbols,
            buffer    = self.buffer,
            on_signal = self._on_signal,
            cfg       = cfg,
            logger    = self.logger,
        )
        self._ws_thread.start()

        # Поток 2: Polling
        self._poll_thread = PollingThread(
            on_signal = self._on_signal,
            cfg       = cfg,
            logger    = self.logger,
        )
        self._poll_thread.start()

        # Поток 3: Tracker
        self._tracker = TrackerThread(
            conn      = self.conn,
            cfg       = cfg,
            logger    = self.logger,
            on_closed = self._on_closed,
        )
        self._tracker.start()

        self.logger.info("Все потоки запущены:")
        self.logger.info(f"  WebSocket:  топ-{len(ws_symbols)} монет (PUMP/DUMP)")
        self.logger.info(f"  Polling:    {cfg['polling_interval_min']} мин (OI/Funding)")
        self.logger.info(f"  Tracker:    {cfg['tracker_interval_sec']} сек (TP/SL)")

    def stop(self):
        self._ws_thread.stop()
        self._poll_thread.stop()
        self._tracker.stop()
        self.conn.close()

    def print_status(self):
        stats = self.conn.execute("""
            SELECT COUNT(*) n,
                   SUM(CASE WHEN pnl_r>0 THEN 1 ELSE 0 END) wins,
                   ROUND(AVG(pnl_r),3) avg_r,
                   ROUND(SUM(pnl_r),3) total_r
            FROM oi_trades WHERE status='closed'
        """).fetchone()

        open_n = self.conn.execute(
            "SELECT COUNT(*) FROM oi_trades WHERE status='open'"
        ).fetchone()[0]

        print(f"\n{'═'*55}")
        print(f"  UNIFIED MONITOR — СТАТУС")
        print(f"{'─'*55}")
        print(f"  WS сигналов:     {self._stats['ws_signals']}")
        print(f"  OI сигналов:     {self._stats['oi_signals']}")
        print(f"  Сделок открыто:  {self._stats['trades']}")
        print(f"  Сделок закрыто:  {self._stats['closed']}")
        print(f"  Открыто сейчас:  {open_n}")

        if stats["n"] and stats["n"] > 0:
            wr = round(stats["wins"]/stats["n"]*100, 1)
            print(f"{'─'*55}")
            print(f"  Закрытых: {stats['n']}  WR={wr}%  "
                  f"avgR={stats['avg_r']}  totalR={stats['total_r']}")

        # Открытые сделки
        trades = self.conn.execute(
            "SELECT * FROM oi_trades WHERE status='open'"
        ).fetchall()
        if trades:
            print(f"{'─'*55}")
            print(f"  Открытые сделки:")
            for t in trades:
                t = dict(t)
                d = "↑" if t["direction"] == "long" else "↓"
                print(f"    {d} {t['symbol']:<14} @ {t['entry_price']:.6g}  "
                      f"TP={t['take_profit']:.6g}  SL={t['stop_loss']:.6g}  "
                      f"[{t.get('source','ws')}]")
        print(f"{'═'*55}\n")


# ─────────────────────────────────────────────
#  ТОЧКА ВХОДА
# ─────────────────────────────────────────────

if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Unified WebSocket + OI Monitor")
    p.add_argument("--db",      default=CFG["db_path"])
    p.add_argument("--symbols", type=int, default=CFG["top_symbols_ws"])
    p.add_argument("--demo",    action="store_true")
    p.add_argument("--once",    action="store_true",
                   help="Один polling прогон и выход")
    p.add_argument("--status",  action="store_true")
    p.add_argument("--token",   default=CFG["telegram_token"])
    p.add_argument("--chat-id", default=CFG["telegram_chat_id"])
    args = p.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%H:%M:%S",
    )
    logger = logging.getLogger("ws_monitor")

    cfg = CFG.copy()
    cfg["db_path"] = args.db
    if args.token:
        cfg["telegram_token"]   = args.token
    if args.chat_id:
        cfg["telegram_chat_id"] = args.chat_id

    if args.demo:
        print("\n" + "═"*55)
        print("  ДЕМО UNIFIED MONITOR")
        print("═"*55 + "\n")

        buf  = PriceBuffer(window_minutes=10)
        sym  = "SOLUSDT"
        base = 150.0
        for i in range(60):
            t = time.time() - (300 - i * 5)
            buf._data.setdefault(sym, deque())
            buf._data[sym].append((t, base, 1000))
        buf._avg_vol[sym] = 1000
        for i in range(5):
            buf.update(sym, base * (1 + 0.016 * (i+1)), 5000)

        import logging as lg
        test_logger = lg.getLogger("demo")
        test_logger.addHandler(lg.NullHandler())
        ws = WSThread([], buf, lambda x: None, cfg, test_logger)
        result = ws._check(sym)
        if result:
            print(f"✅ WebSocket PUMP обнаружен!")
            print(f"   {result['symbol']} {result['chg_pct']:+.2f}% "
                  f"за {result['window']}  score={result['score']}/3")

        # OI сигнал
        oi_sig = {
            "symbol": "BTCUSDT", "event_type": "ACCUMULATION",
            "direction": "long", "score": 5, "price": 62000,
            "chg_pct": 6.8, "oi_change_pct": 6.8,
            "funding_rate": -0.032, "vol_ratio": 1.0,
            "liq_usdt": 850000, "window": "1ч",
            "signals": ["OI+6.8%/1ч", "Funding негативный",
                        "Ликвидации шортов $850K"],
            "detail": ["OI+6.8%/1ч", "Funding негативный"],
            "source": "polling",
        }
        print(f"\n✅ Polling ACCUMULATION сигнал:")
        print(f"   {oi_sig['symbol']} OI+{oi_sig['oi_change_pct']:.1f}%  "
              f"funding={oi_sig['funding_rate']:.4f}%  score={oi_sig['score']}/8")

        print(f"\n{'═'*55}")
        print("  Запуск: python3 ws_monitor.py --symbols 200")
        print(f"{'═'*55}\n")

    elif args.status:
        conn = init_db(cfg["db_path"])
        monitor = UnifiedMonitor.__new__(UnifiedMonitor)
        monitor.cfg    = cfg
        monitor.logger = logger
        monitor.conn   = conn
        monitor._stats = {"ws_signals":0,"oi_signals":0,"trades":0,"closed":0}
        monitor._lock  = threading.Lock()
        monitor.print_status()
        conn.close()

    elif args.once:
        logger.info("Один polling прогон...")
        conn    = init_db(cfg["db_path"])
        results = []
        def collect(sig):
            results.append(sig)
            logger.info(f"  Сигнал: {sig['event_type']} {sig['symbol']} score={sig['score']}")
        pt = PollingThread(collect, cfg, logger)
        pt._running = True
        pt._scan()
        logger.info(f"Найдено сигналов: {len(results)}")
        conn.close()

    else:
        monitor = UnifiedMonitor(cfg, logger)
        logger.info("Загружаю топ монет...")
        symbols = _get_symbols_bybit(args.symbols)
        logger.info(f"WebSocket: {len(symbols)} монет")
        logger.info("Unified Monitor запущен. Ctrl+C для остановки.\n")

        try:
            monitor.start(symbols)
            while True:
                time.sleep(300)
                monitor.print_status()
        except KeyboardInterrupt:
            logger.info("\nОстановка...")
            monitor.stop()
            monitor.print_status()
