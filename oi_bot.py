"""
╔══════════════════════════════════════════════════════════╗
║   OI_BOT.PY — отслеживание крупных игроков               ║
║                                                          ║
║  Источники данных:                                       ║
║    Bybit  — OI, funding, liquidations, tickers           ║
║    Binance — OI, funding, tickers, long/short ratio      ║
║                                                          ║
║  Что ищем:                                               ║
║    🐋 ACCUMULATION  — крупный игрок набирает лонг        ║
║    🔴 DISTRIBUTION  — умные деньги выходят / шортят      ║
║    💥 SHORT SQUEEZE — охота за шортами                   ║
║    📉 LONG SQUEEZE  — охота за лонгами                   ║
║    🚀 PUMP          — аномальный рост OI + цены          ║
║    💣 DUMP          — аномальное падение OI + цены       ║
║                                                          ║
║  Алгоритм:                                               ║
║    1. Загружаем данные с Bybit + Binance (400 монет)     ║
║    2. Считаем 8 независимых сигналов на монету           ║
║    3. Комбинируем в итоговый score + тип события         ║
║    4. Открываем бумажную сделку если score >= порога     ║
║    5. Шлём алерт в Telegram с объяснением                ║
║                                                          ║
║  Запуск:                                                 ║
║    python oi_bot.py              # демон каждые 5 мин    ║
║    python oi_bot.py --once       # один прогон           ║
║    python oi_bot.py --demo       # тест без сети         ║
║    python oi_bot.py --symbol BTC # одна монета           ║
╚══════════════════════════════════════════════════════════╝
"""

import sys
import json
import time
import logging
import argparse
import sqlite3
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from pathlib import Path

import numpy as np
import requests

sys.path.insert(0, str(Path(__file__).parent))

# ─────────────────────────────────────────────
#  КОНФИГ
# ─────────────────────────────────────────────

OI_CFG = {
    # Источники
    "top_symbols_bybit":   400,
    "top_symbols_binance": 400,

    # Интервалы OI для Bybit
    "oi_interval":     "15min",   # 5min / 15min / 1h
    "oi_lookback":     8,         # свечей OI для анализа (8×15м = 2ч)

    # Пороги сигналов
    "oi_change_strong":    4.0,   # % изменение OI за период = сильный
    "oi_change_extreme":   8.0,   # % изменение OI = экстремальный
    "price_change_strong": 3.0,   # % изменение цены = сильный
    "funding_extreme":     0.05,  # % funding = экстремальный (перекос)
    "funding_strong":      0.02,  # % funding = сильный
    "volume_spike_mult":   3.0,   # объём > N×среднего = спайк
    "liq_large_usdt":      500_000,  # размер ликвидации = крупная

    # Скоринг
    "min_score_signal":    3,     # мин баллов для сигнала
    "min_score_trade":     5,     # мин баллов для открытия сделки
    "max_score":           8,     # максимум баллов

    # Торговля
    "paper_only":          True,
    "deposit_usdt":        145_000,
    "risk_per_trade_pct":  0.3,
    "max_open_trades":     10,
    "default_rr":          2.5,   # RR для расчёта TP
    "default_sl_pct":      3.0,   # % стоп от цены

    # Расписание
    "check_interval_min":  5,

    # Telegram
    "telegram_token":  "",
    "telegram_chat_id": "",

    # БД
    "db_path": "trading.db",

    # Логи
    "log_file":  "oi_bot.log",
    "log_level": "INFO",
}

BYBIT_API   = "https://api.bybit.com"
BINANCE_API = "https://fapi.binance.com/fapi/v1"


# ─────────────────────────────────────────────
#  БД — таблица oi_signals
# ─────────────────────────────────────────────

def init_oi_db(db_path: str) -> sqlite3.Connection:
    """Инициализирует/подключается к БД с таблицей oi_signals."""
    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS oi_signals (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol          TEXT NOT NULL,
            signal_time     TEXT NOT NULL,
            event_type      TEXT NOT NULL,
            direction       TEXT NOT NULL,
            score           INTEGER NOT NULL,
            price           REAL,
            oi_change_pct   REAL,
            funding_rate    REAL,
            volume_ratio    REAL,
            liq_usdt        REAL,
            reasoning       TEXT,
            raw_json        TEXT,
            status          TEXT DEFAULT 'new'
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS oi_trades (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            signal_id       INTEGER,
            symbol          TEXT NOT NULL,
            direction       TEXT NOT NULL,
            entry_price     REAL,
            stop_loss       REAL,
            take_profit     REAL,
            entry_time      TEXT,
            exit_time       TEXT,
            exit_price      REAL,
            exit_reason     TEXT,
            pnl_pct         REAL,
            pnl_r           REAL,
            status          TEXT DEFAULT 'open',
            FOREIGN KEY (signal_id) REFERENCES oi_signals(id)
        )
    """)
    conn.commit()
    return conn


# ─────────────────────────────────────────────
#  ЗАГРУЗКА ДАННЫХ
# ─────────────────────────────────────────────

def get_symbols_bybit(n: int) -> list[str]:
    """Топ N монет с Bybit по объёму."""
    try:
        r = requests.get(f"{BYBIT_API}/v5/market/tickers",
            params={"category": "linear"}, timeout=10)
        if r.status_code == 200 and r.json().get("retCode") == 0:
            tickers = r.json()["result"]["list"]
            usdt = [t for t in tickers
                    if t["symbol"].endswith("USDT")
                    and float(t.get("turnover24h", 0)) > 0]
            usdt.sort(key=lambda x: float(x.get("turnover24h", 0)), reverse=True)
            return [t["symbol"] for t in usdt[:n]]
    except Exception:
        pass
    return []


def get_symbols_binance(n: int) -> list[str]:
    """Топ N монет с Binance Futures по объёму."""
    try:
        r = requests.get(f"{BINANCE_API}/ticker/24hr", timeout=10)
        if r.status_code == 200:
            tickers = r.json()
            usdt = [t for t in tickers
                    if t["symbol"].endswith("USDT")
                    and not t["symbol"].startswith("1000000")]
            usdt.sort(key=lambda x: float(x.get("quoteVolume", 0)), reverse=True)
            return [t["symbol"] for t in usdt[:n]]
    except Exception:
        pass
    return []


def get_combined_symbols(cfg: dict) -> list[str]:
    """Объединяет монеты с обеих бирж без дублей."""
    bybit   = set(get_symbols_bybit(cfg["top_symbols_bybit"]))
    binance = set(get_symbols_binance(cfg["top_symbols_binance"]))
    # Приоритет монетам которые есть на обеих биржах
    both   = bybit & binance
    only_b = bybit - both
    only_n = binance - both
    result = list(both) + list(only_b) + list(only_n)
    return result


def get_bybit_oi(symbol: str, interval: str = "15min",
                  limit: int = 10) -> list[dict]:
    """OI с Bybit за последние N периодов."""
    try:
        r = requests.get(f"{BYBIT_API}/v5/market/open-interest",
            params={"category": "linear", "symbol": symbol,
                    "intervalTime": interval, "limit": limit}, timeout=8)
        if r.status_code == 200 and r.json().get("retCode") == 0:
            return r.json()["result"]["list"]
    except Exception:
        pass
    return []


def get_binance_oi(symbol: str) -> dict | None:
    """Текущий OI с Binance."""
    try:
        r = requests.get(f"{BINANCE_API}/openInterest",
            params={"symbol": symbol}, timeout=8)
        if r.status_code == 200:
            return r.json()
    except Exception:
        pass
    return None


def get_bybit_ticker(symbol: str) -> dict | None:
    """Ticker с Bybit — цена, funding, объём."""
    try:
        r = requests.get(f"{BYBIT_API}/v5/market/tickers",
            params={"category": "linear", "symbol": symbol}, timeout=8)
        if r.status_code == 200 and r.json().get("retCode") == 0:
            items = r.json()["result"]["list"]
            if items:
                t = items[0]
                return {
                    "price":        float(t.get("lastPrice", 0)),
                    "change_24h":   float(t.get("price24hPcnt", 0)) * 100,
                    "volume_24h":   float(t.get("turnover24h", 0)),
                    "funding_rate": float(t.get("fundingRate", 0)) * 100,
                    "oi":           float(t.get("openInterestValue", 0)),
                    "high_24h":     float(t.get("highPrice24h", 0)),
                    "low_24h":      float(t.get("lowPrice24h", 0)),
                }
    except Exception:
        pass
    return None


def get_bybit_liquidations(symbol: str, limit: int = 50) -> list[dict]:
    """Последние ликвидации с Bybit."""
    try:
        r = requests.get(f"{BYBIT_API}/v5/market/liquidation",
            params={"category": "linear", "symbol": symbol,
                    "limit": limit}, timeout=8)
        if r.status_code == 200 and r.json().get("retCode") == 0:
            return r.json()["result"]["list"]
    except Exception:
        pass
    return []


def get_binance_ls_ratio(symbol: str) -> dict | None:
    """Long/Short ratio с Binance — соотношение позиций."""
    try:
        r = requests.get(f"{BINANCE_API}/globalLongShortAccountRatio",
            params={"symbol": symbol, "period": "15m", "limit": 3},
            timeout=8)
        if r.status_code == 200:
            data = r.json()
            if data:
                return {
                    "long_pct":  float(data[0].get("longAccount", 0)) * 100,
                    "short_pct": float(data[0].get("shortAccount", 0)) * 100,
                    "ratio":     float(data[0].get("longShortRatio", 1)),
                }
    except Exception:
        pass
    return None


# ─────────────────────────────────────────────
#  АНАЛИЗ — 8 СИГНАЛОВ
# ─────────────────────────────────────────────

@dataclass
class OISignalData:
    symbol:         str
    event_type:     str       # ACCUMULATION / DISTRIBUTION / SHORT_SQUEEZE / LONG_SQUEEZE / PUMP / DUMP
    direction:      str       # long / short
    score:          int       # 0-8
    price:          float
    oi_change_pct:  float
    funding_rate:   float
    volume_ratio:   float
    liq_usdt:       float
    signals:        list[str] = field(default_factory=list)   # сработавшие сигналы
    reasoning:      str = ""  # объяснение для Telegram


def analyze_symbol(symbol: str, cfg: dict,
                   logger: logging.Logger) -> OISignalData | None:
    """
    Анализирует монету по 8 независимым сигналам.
    Возвращает OISignalData или None если ничего интересного.
    """
    # ── Загружаем данные ─────────────────────
    ticker = get_bybit_ticker(symbol)
    if not ticker or ticker["price"] <= 0:
        return None

    price      = ticker["price"]
    funding    = ticker["funding_rate"]
    chg_24h    = ticker["change_24h"]
    vol_24h    = ticker["volume_24h"]

    # OI история (8 периодов × 15м = 2ч)
    oi_history = get_bybit_oi(symbol, cfg["oi_interval"], cfg["oi_lookback"])
    if len(oi_history) < 3:
        return None

    oi_now  = float(oi_history[0].get("openInterest", 0))
    oi_1h   = float(oi_history[3].get("openInterest", 0)) if len(oi_history) > 3 else oi_now
    oi_2h   = float(oi_history[-1].get("openInterest", 0))

    oi_chg_15m = (oi_now - float(oi_history[1].get("openInterest", oi_now))) \
                 / float(oi_history[1].get("openInterest", oi_now) or 1) * 100
    oi_chg_1h  = (oi_now - oi_1h) / (oi_1h or 1) * 100
    oi_chg_2h  = (oi_now - oi_2h) / (oi_2h or 1) * 100

    # Ликвидации
    liquids    = get_bybit_liquidations(symbol, limit=30)
    liq_long   = sum(float(l.get("size", 0)) * price
                     for l in liquids if l.get("side") == "Buy")
    liq_short  = sum(float(l.get("size", 0)) * price
                     for l in liquids if l.get("side") == "Sell")
    liq_total  = liq_long + liq_short

    # Long/Short ratio с Binance (дополнительный источник)
    ls_ratio = get_binance_ls_ratio(symbol)

    # ── 8 независимых сигналов ───────────────
    bull_signals = []
    bear_signals = []

    th = cfg

    # 1. OI резко растёт за 15м
    if abs(oi_chg_15m) > th["oi_change_strong"]:
        if oi_chg_15m > 0:
            bull_signals.append(f"OI+{oi_chg_15m:.1f}%/15м (новые деньги входят)")
        else:
            bear_signals.append(f"OI{oi_chg_15m:.1f}%/15м (позиции закрываются)")

    # 2. OI растёт 2ч подряд
    if oi_chg_2h > th["oi_change_strong"] * 1.5:
        bull_signals.append(f"OI+{oi_chg_2h:.1f}%/2ч (устойчивое накопление)")
    elif oi_chg_2h < -th["oi_change_strong"] * 1.5:
        bear_signals.append(f"OI{oi_chg_2h:.1f}%/2ч (устойчивый выход)")

    # 3. Funding rate — перекос позиций
    if abs(funding) > th["funding_extreme"]:
        if funding < -th["funding_extreme"]:
            bull_signals.append(f"Funding={funding:.4f}% (шорты переплачивают → squeeze)")
        elif funding > th["funding_extreme"]:
            bear_signals.append(f"Funding=+{funding:.4f}% (лонги переплачивают → опасно)")
    elif abs(funding) > th["funding_strong"]:
        if funding < 0:
            bull_signals.append(f"Funding={funding:.4f}% (перевес шортов)")
        else:
            bear_signals.append(f"Funding=+{funding:.4f}% (рынок перекуплен)")

    # 4. OI растёт но цена не двигается (поглощение)
    if oi_chg_1h > th["oi_change_strong"] and abs(chg_24h) < 1.0:
        bull_signals.append(
            f"OI+{oi_chg_1h:.1f}%/1ч но цена flat → поглощение продавцов 🐋")

    # 5. OI падает при росте цены (слабое движение)
    if oi_chg_1h < -th["oi_change_strong"] and chg_24h > th["price_change_strong"]:
        bear_signals.append(
            f"OI{oi_chg_1h:.1f}% при росте +{chg_24h:.1f}% → умные деньги выходят")

    # 6. Крупные ликвидации шортов (short squeeze)
    if liq_short > th["liq_large_usdt"]:
        bull_signals.append(
            f"Ликвидации шортов ${liq_short/1e3:.0f}K → short squeeze 💥")

    # 7. Крупные ликвидации лонгов (long squeeze)
    if liq_long > th["liq_large_usdt"]:
        bear_signals.append(
            f"Ликвидации лонгов ${liq_long/1e3:.0f}K → long squeeze 📉")

    # 8. Long/Short ratio аномальный (с Binance)
    if ls_ratio:
        if ls_ratio["long_pct"] < 35:
            bull_signals.append(
                f"L/S={ls_ratio['long_pct']:.0f}%/{ls_ratio['short_pct']:.0f}% "
                f"(шортов слишком много → потенциальный squeeze)")
        elif ls_ratio["long_pct"] > 70:
            bear_signals.append(
                f"L/S={ls_ratio['long_pct']:.0f}%/{ls_ratio['short_pct']:.0f}% "
                f"(все в лонге → опасно)")

    # ── Определяем итоговый сигнал ───────────
    bull_score = len(bull_signals)
    bear_score = len(bear_signals)

    if bull_score == 0 and bear_score == 0:
        return None

    # Побеждает сторона с большим score
    if bull_score >= bear_score:
        direction  = "long"
        score      = bull_score
        signals    = bull_signals
    else:
        direction  = "short"
        score      = bear_score
        signals    = bear_signals

    if score < cfg["min_score_signal"]:
        return None

    # ── Тип события ──────────────────────────
    event_type = _classify_event(
        direction, oi_chg_15m, oi_chg_1h,
        chg_24h, funding, liq_long, liq_short, ls_ratio, cfg
    )

    # ── Формируем объяснение ─────────────────
    reasoning = _build_reasoning(
        symbol, event_type, direction, score,
        signals, price, oi_chg_15m, oi_chg_1h,
        oi_chg_2h, funding, liq_total, chg_24h, ls_ratio
    )

    return OISignalData(
        symbol        = symbol,
        event_type    = event_type,
        direction     = direction,
        score         = score,
        price         = price,
        oi_change_pct = round(oi_chg_1h, 2),
        funding_rate  = round(funding, 4),
        volume_ratio  = round(vol_24h, 0),
        liq_usdt      = round(liq_total, 0),
        signals       = signals,
        reasoning     = reasoning,
    )


def _classify_event(direction, oi_15m, oi_1h, price_chg,
                     funding, liq_long, liq_short,
                     ls_ratio, cfg) -> str:
    """Классифицирует тип события по приоритету."""
    th = cfg

    if direction == "long":
        # PUMP: аномальный рост OI + цены (приоритет)
        if oi_15m > th["oi_change_extreme"] and price_chg > th["price_change_strong"]:
            return "PUMP"
        # SHORT_SQUEEZE: крупные ликвидации шортов
        if liq_short > th["liq_large_usdt"]:
            return "SHORT_SQUEEZE"
        # ACCUMULATION: OI растёт но цена flat (поглощение)
        if oi_1h > th["oi_change_strong"] and abs(price_chg) < 2.0:
            return "ACCUMULATION"
        return "ACCUMULATION"
    else:
        # LONG_SQUEEZE: крупные ликвидации лонгов
        if liq_long > th["liq_large_usdt"]:
            return "LONG_SQUEEZE"
        # DUMP: аномальное падение OI + цены (оба отрицательные)
        if oi_1h < -th["oi_change_extreme"] and price_chg < -th["price_change_strong"]:
            return "DUMP"
        # DISTRIBUTION: OI падает при росте цены (умные деньги выходят)
        if oi_1h < -th["oi_change_strong"] and price_chg > 1.5:
            return "DISTRIBUTION"
        return "DISTRIBUTION"


def _build_reasoning(symbol, event_type, direction, score,
                      signals, price, oi_15m, oi_1h, oi_2h,
                      funding, liq_total, price_chg, ls_ratio) -> str:
    """Строит текстовое объяснение сигнала."""
    event_desc = {
        "ACCUMULATION": "🐋 Накопление — крупный игрок набирает позицию",
        "DISTRIBUTION": "🔴 Распределение — умные деньги выходят",
        "SHORT_SQUEEZE": "💥 Short Squeeze — охота за шортами",
        "LONG_SQUEEZE":  "📉 Long Squeeze — охота за лонгами",
        "PUMP":          "🚀 Pump — аномальный рост OI + цены",
        "DUMP":          "💣 Dump — аномальное падение OI + цены",
    }

    lines = [
        event_desc.get(event_type, event_type),
        "",
        f"Монета:      {symbol}",
        f"Цена:        {price}",
        f"OI 15м:      {oi_15m:+.2f}%",
        f"OI 1ч:       {oi_1h:+.2f}%",
        f"OI 2ч:       {oi_2h:+.2f}%",
        f"Funding:     {funding:+.4f}%",
        f"Цена 24ч:    {price_chg:+.2f}%",
        f"Ликвидации:  ${liq_total/1e3:.0f}K",
    ]

    if ls_ratio:
        lines.append(
            f"L/S ratio:   {ls_ratio['long_pct']:.0f}% / {ls_ratio['short_pct']:.0f}%")

    lines += ["", "Сигналы:"]
    for s in signals:
        lines.append(f"  ✅ {s}")

    lines.append(f"\nСкор: {score}/8")
    return "\n".join(lines)


# ─────────────────────────────────────────────
#  БУМАЖНАЯ ТОРГОВЛЯ
# ─────────────────────────────────────────────

def open_oi_trade(conn: sqlite3.Connection,
                   sig: OISignalData, cfg: dict) -> int | None:
    """Открывает бумажную сделку по OI сигналу."""
    price    = sig.price
    sl_pct   = cfg["default_sl_pct"] / 100
    rr       = cfg["default_rr"]

    if sig.direction == "long":
        sl = round(price * (1 - sl_pct), 8)
        tp = round(price * (1 + sl_pct * rr), 8)
    else:
        sl = round(price * (1 + sl_pct), 8)
        tp = round(price * (1 - sl_pct * rr), 8)

    # Проверяем лимит открытых сделок
    open_count = conn.execute(
        "SELECT COUNT(*) FROM oi_trades WHERE status='open'"
    ).fetchone()[0]
    if open_count >= cfg["max_open_trades"]:
        return None

    # Не открываем если уже есть открытая по этой монете
    existing = conn.execute(
        "SELECT id FROM oi_trades WHERE symbol=? AND status='open'",
        (sig.symbol,)
    ).fetchone()
    if existing:
        return None

    # Сохраняем сигнал
    signal_id = conn.execute("""
        INSERT INTO oi_signals
            (symbol, signal_time, event_type, direction, score,
             price, oi_change_pct, funding_rate, volume_ratio,
             liq_usdt, reasoning, status)
        VALUES (?,datetime('now'),?,?,?,?,?,?,?,?,?,'traded')
    """, (sig.symbol, sig.event_type, sig.direction, sig.score,
          sig.price, sig.oi_change_pct, sig.funding_rate,
          sig.volume_ratio, sig.liq_usdt, sig.reasoning)
    ).lastrowid

    # Открываем сделку
    trade_id = conn.execute("""
        INSERT INTO oi_trades
            (signal_id, symbol, direction, entry_price,
             stop_loss, take_profit, entry_time, status)
        VALUES (?,?,?,?,?,?,datetime('now'),'open')
    """, (signal_id, sig.symbol, sig.direction, price, sl, tp)
    ).lastrowid

    conn.commit()
    return trade_id


def check_oi_trades(conn: sqlite3.Connection,
                     logger: logging.Logger,
                     cfg: dict) -> int:
    """Проверяет открытые OI сделки — закрывает по TP/SL."""
    trades = conn.execute(
        "SELECT * FROM oi_trades WHERE status='open'"
    ).fetchall()

    closed = 0
    for trade in trades:
        trade   = dict(trade)
        symbol  = trade["symbol"]
        ticker  = get_bybit_ticker(symbol)
        if not ticker:
            continue

        price    = ticker["price"]
        entry    = trade["entry_price"]
        sl       = trade["stop_loss"]
        tp       = trade["take_profit"]
        direction = trade["direction"]

        exit_price  = None
        exit_reason = None

        if direction == "long":
            if price <= sl:
                exit_price, exit_reason = sl, "stop_hit"
            elif price >= tp:
                exit_price, exit_reason = tp, "target_hit"
        else:
            if price >= sl:
                exit_price, exit_reason = sl, "stop_hit"
            elif price <= tp:
                exit_price, exit_reason = tp, "target_hit"

        # Таймаут — 48 часов
        entry_dt = datetime.fromisoformat(trade["entry_time"])
        if datetime.now() - entry_dt > timedelta(hours=48):
            exit_price, exit_reason = price, "expired"

        if exit_price:
            sign    = 1 if direction == "long" else -1
            pnl_pct = (exit_price - entry) / entry * sign * 100
            risk    = abs(entry - sl)
            pnl_r   = pnl_pct / 100 * entry / risk if risk > 0 else 0

            conn.execute("""
                UPDATE oi_trades
                SET exit_price=?, exit_reason=?, exit_time=datetime('now'),
                    pnl_pct=?, pnl_r=?, status='closed'
                WHERE id=?
            """, (round(exit_price, 8), exit_reason,
                  round(pnl_pct, 3), round(pnl_r, 3),
                  trade["id"]))
            conn.commit()

            icon = "🎯" if exit_reason == "target_hit" else "🛑" if exit_reason == "stop_hit" else "⏰"
            logger.info(
                f"  {icon} OI Trade #{trade['id']} {symbol} {direction} "
                f"CLOSED [{exit_reason}]  P&L={pnl_pct:+.2f}%  R={pnl_r:+.2f}"
            )
            closed += 1

    return closed


# ─────────────────────────────────────────────
#  TELEGRAM
# ─────────────────────────────────────────────

def send_oi_alert(sig: OISignalData, trade_id: int | None,
                   cfg: dict) -> bool:
    """Отправляет алерт о OI сигнале в Telegram."""
    token   = cfg.get("telegram_token", "")
    chat_id = cfg.get("telegram_chat_id", "")
    if not token or not chat_id:
        return False

    icons = {
        "ACCUMULATION": "🐋",
        "DISTRIBUTION": "🔴",
        "SHORT_SQUEEZE": "💥",
        "LONG_SQUEEZE":  "📉",
        "PUMP":          "🚀",
        "DUMP":          "💣",
    }
    icon  = icons.get(sig.event_type, "📊")
    dir_t = "LONG ↑" if sig.direction == "long" else "SHORT ↓"
    stars = "⭐" * sig.score + "☆" * (8 - sig.score)

    text = (
        f"{icon} <b>{sig.event_type}</b>\n\n"
        f"<b>{sig.symbol}</b>  {dir_t}\n"
        f"Цена: <code>{sig.price}</code>\n"
        f"OI 1ч: {sig.oi_change_pct:+.2f}%\n"
        f"Funding: {sig.funding_rate:+.4f}%\n"
        f"Ликвидации: ${sig.liq_usdt/1e3:.0f}K\n\n"
        f"<b>Сигналы:</b>\n"
        + "\n".join(f"  ✅ {s}" for s in sig.signals[:4])
        + f"\n\nСкор: {stars} ({sig.score}/8)"
        + (f"\n📋 Сделка #{trade_id} открыта [paper]" if trade_id else "")
    )

    try:
        r = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": text, "parse_mode": "HTML"},
            timeout=10,
        )
        return r.status_code == 200
    except Exception:
        return False


def send_oi_stats(conn: sqlite3.Connection, cfg: dict):
    """Отправляет статистику OI бота в Telegram."""
    token   = cfg.get("telegram_token", "")
    chat_id = cfg.get("telegram_chat_id", "")
    if not token or not chat_id:
        return

    stats = conn.execute("""
        SELECT COUNT(*) n,
               SUM(CASE WHEN pnl_r > 0 THEN 1 ELSE 0 END) wins,
               ROUND(AVG(pnl_r), 3) avg_r,
               ROUND(SUM(pnl_r), 3) total_r
        FROM oi_trades WHERE status='closed'
    """).fetchone()

    if not stats or stats["n"] == 0:
        return

    wr = round(stats["wins"]/stats["n"]*100, 1)
    text = (
        f"📊 <b>OI БОТ — СТАТИСТИКА</b>\n\n"
        f"Сделок: {stats['n']}\n"
        f"WR: <b>{wr}%</b>\n"
        f"Avg R: {stats['avg_r']}\n"
        f"Total R: <b>{stats['total_r']}</b>"
    )
    try:
        requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": text, "parse_mode": "HTML"},
            timeout=10,
        )
    except Exception:
        pass


# ─────────────────────────────────────────────
#  ГЛАВНЫЙ ПРОГОН
# ─────────────────────────────────────────────

def run_oi_scan(conn: sqlite3.Connection,
                logger: logging.Logger,
                cfg: dict = OI_CFG) -> dict:
    """
    Один полный прогон OI бота:
    1. Загружает список монет
    2. Анализирует каждую
    3. Открывает сделки по сильным сигналам
    4. Проверяет открытые сделки
    """
    start = datetime.now(timezone.utc)
    logger.info("━" * 50)
    logger.info("OI BOT: запуск скана")

    # Закрываем открытые сделки сначала
    closed = check_oi_trades(conn, logger, cfg)
    if closed:
        logger.info(f"  Закрыто сделок: {closed}")

    # Загружаем монеты
    logger.info("Загружаю список монет...")
    symbols = get_combined_symbols(cfg)
    logger.info(f"Монет для анализа: {len(symbols)}")

    found   = []
    traded  = 0
    errors  = 0

    for i, symbol in enumerate(symbols):
        try:
            sig = analyze_symbol(symbol, cfg, logger)
            time.sleep(0.1)  # rate limit

            if sig is None:
                continue

            found.append(sig)
            logger.info(
                f"  {'🐋' if sig.event_type=='ACCUMULATION' else '🔴' if sig.event_type=='DISTRIBUTION' else '💥'} "
                f"{symbol:<14} [{sig.event_type}] {sig.direction.upper()} "
                f"score={sig.score}/8  OI={sig.oi_change_pct:+.1f}%  "
                f"F={sig.funding_rate:+.3f}%"
            )

            # Открываем сделку если score достаточный
            if sig.score >= cfg["min_score_trade"]:
                trade_id = open_oi_trade(conn, sig, cfg)
                if trade_id:
                    traded += 1
                    logger.info(
                        f"    📋 Сделка #{trade_id} открыта: "
                        f"{symbol} {sig.direction.upper()} @ {sig.price}"
                    )
                    send_oi_alert(sig, trade_id, cfg)
                elif sig.score >= cfg["min_score_signal"]:
                    # Не торгуем но шлём алерт
                    conn.execute("""
                        INSERT INTO oi_signals
                            (symbol, signal_time, event_type, direction, score,
                             price, oi_change_pct, funding_rate, volume_ratio,
                             liq_usdt, reasoning, status)
                        VALUES (?,datetime('now'),?,?,?,?,?,?,?,?,?,'alert')
                    """, (sig.symbol, sig.event_type, sig.direction, sig.score,
                          sig.price, sig.oi_change_pct, sig.funding_rate,
                          sig.volume_ratio, sig.liq_usdt, sig.reasoning))
                    conn.commit()
                    if sig.score >= 4:
                        send_oi_alert(sig, None, cfg)

        except Exception as e:
            errors += 1
            if errors <= 3:
                logger.warning(f"  {symbol}: ошибка — {e}")

        if (i + 1) % 50 == 0:
            logger.info(f"  Прогресс: {i+1}/{len(symbols)} монет...")

    elapsed = (datetime.now(timezone.utc) - start).total_seconds()
    logger.info(
        f"OI BOT завершён за {elapsed:.0f}с: "
        f"проверено={len(symbols)}  "
        f"сигналов={len(found)}  "
        f"сделок открыто={traded}"
    )

    return {
        "symbols":  len(symbols),
        "signals":  len(found),
        "traded":   traded,
        "elapsed":  elapsed,
    }


# ─────────────────────────────────────────────
#  СТАТУС И СТАТИСТИКА
# ─────────────────────────────────────────────

def print_oi_status(conn: sqlite3.Connection):
    """Показывает текущий статус OI бота."""
    print(f"\n{'═'*60}")
    print(f"  OI БОТ — СТАТУС")
    print(f"{'═'*60}")

    # Открытые сделки
    trades = conn.execute(
        "SELECT * FROM oi_trades WHERE status='open' ORDER BY entry_time DESC"
    ).fetchall()

    print(f"\n  Открытых сделок: {len(trades)}")
    for t in trades:
        t = dict(t)
        ticker = get_bybit_ticker(t["symbol"])
        price  = ticker["price"] if ticker else t["entry_price"]
        sign   = 1 if t["direction"] == "long" else -1
        pnl    = (price - t["entry_price"]) / t["entry_price"] * sign * 100
        print(
            f"  {'↑' if t['direction']=='long' else '↓'} "
            f"{t['symbol']:<14} @ {t['entry_price']:.6g}  "
            f"P&L={pnl:+.2f}%  "
            f"TP={t['take_profit']:.6g}  SL={t['stop_loss']:.6g}"
        )

    # Статистика закрытых
    stats = conn.execute("""
        SELECT COUNT(*) n,
               SUM(CASE WHEN pnl_r > 0 THEN 1 ELSE 0 END) wins,
               ROUND(AVG(pnl_r), 3) avg_r,
               ROUND(SUM(pnl_r), 3) total_r,
               MIN(pnl_r) worst, MAX(pnl_r) best
        FROM oi_trades WHERE status='closed'
    """).fetchone()

    print(f"\n  Закрытых сделок: {stats['n']}")
    if stats["n"] > 0:
        wr = round(stats["wins"]/stats["n"]*100, 1)
        print(f"  WR:    {wr}%")
        print(f"  Avg R: {stats['avg_r']}")
        print(f"  Total R: {stats['total_r']}")
        print(f"  Лучшая: {stats['best']:+.2f}R  Худшая: {stats['worst']:+.2f}R")

    # Типы событий
    events = conn.execute("""
        SELECT event_type, COUNT(*) n,
               SUM(CASE WHEN direction='long' THEN 1 ELSE 0 END) longs
        FROM oi_signals WHERE status IN ('traded','alert')
        GROUP BY event_type ORDER BY n DESC
    """).fetchall()

    if events:
        print(f"\n  Типы сигналов:")
        for e in events:
            print(f"    {e['event_type']:<20} n={e['n']}  long={e['longs']}")

    print(f"{'═'*60}\n")


# ─────────────────────────────────────────────
#  ТОЧКА ВХОДА
# ─────────────────────────────────────────────

if __name__ == "__main__":
    p = argparse.ArgumentParser(description="OI Bot — отслеживание крупных игроков")
    p.add_argument("--db",       default=OI_CFG["db_path"])
    p.add_argument("--once",     action="store_true", help="Один прогон и выход")
    p.add_argument("--status",   action="store_true", help="Показать статус")
    p.add_argument("--symbol",   default="", help="Анализировать одну монету")
    p.add_argument("--demo",     action="store_true", help="Демо без сети")
    p.add_argument("--interval", type=int,
                   default=OI_CFG["check_interval_min"],
                   help="Интервал прогонов (минут)")
    p.add_argument("--token",    default=OI_CFG["telegram_token"])
    p.add_argument("--chat-id",  default=OI_CFG["telegram_chat_id"])
    args = p.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%H:%M:%S",
    )
    logger = logging.getLogger("oi_bot")

    cfg = OI_CFG.copy()
    cfg["db_path"]         = args.db
    cfg["check_interval_min"] = args.interval
    if args.token:
        cfg["telegram_token"]   = args.token
    if args.chat_id:
        cfg["telegram_chat_id"] = args.chat_id

    conn = init_oi_db(cfg["db_path"])

    # ── Демо ────────────────────────────────
    if args.demo:
        print("\n" + "═"*58)
        print("  ДЕМО OI БОТА")
        print("  (симулирует сигнал без реальных данных)")
        print("═"*58 + "\n")

        # Симулируем накопление
        fake = OISignalData(
            symbol        = "BTCUSDT",
            event_type    = "ACCUMULATION",
            direction     = "long",
            score         = 5,
            price         = 62000.0,
            oi_change_pct = 6.8,
            funding_rate  = -0.032,
            volume_ratio  = 1200000000,
            liq_usdt      = 850000,
            signals       = [
                "OI+6.8%/1ч (новые деньги входят)",
                "Funding=-0.032% (шорты переплачивают → squeeze)",
                "OI+6.8%/1ч но цена flat → поглощение продавцов 🐋",
                "Ликвидации шортов $850K → short squeeze 💥",
                "L/S=32%/68% (шортов слишком много → потенциальный squeeze)",
            ],
            reasoning = "Демо сигнал",
        )
        print(f"{'─'*58}")
        print(f"  Событие: 🐋 {fake.event_type}")
        print(f"  Монета:  {fake.symbol}  {fake.direction.upper()}")
        print(f"  Скор:    {'⭐'*fake.score + '☆'*(8-fake.score)} ({fake.score}/8)")
        print(f"{'─'*58}")
        for s in fake.signals:
            print(f"  ✅ {s}")
        print(f"{'─'*58}")
        print(f"\nТелеграм сообщение:\n")
        # Показываем как выглядит алерт
        icons = {"ACCUMULATION":"🐋","DISTRIBUTION":"🔴",
                 "SHORT_SQUEEZE":"💥","LONG_SQUEEZE":"📉",
                 "PUMP":"🚀","DUMP":"💣"}
        print(
            f"{icons[fake.event_type]} {fake.event_type}\n\n"
            f"{fake.symbol}  LONG ↑\n"
            f"Цена: {fake.price}\n"
            f"OI 1ч: {fake.oi_change_pct:+.2f}%\n"
            f"Funding: {fake.funding_rate:+.4f}%\n\n"
            f"Сигналы:\n"
            + "\n".join(f"  ✅ {s}" for s in fake.signals)
            + f"\n\nСкор: {'⭐'*fake.score+'☆'*(8-fake.score)} ({fake.score}/8)"
        )
        print(f"\n{'═'*58}")
        conn.close()

    # ── Один символ ─────────────────────────
    elif args.symbol:
        sym = args.symbol.upper()
        if not sym.endswith("USDT"):
            sym += "USDT"
        print(f"\nАнализирую {sym}...")
        sig = analyze_symbol(sym, cfg, logger)
        if sig:
            print(f"\nСигнал найден!")
            print(f"  Событие:   {sig.event_type}")
            print(f"  Направление: {sig.direction.upper()}")
            print(f"  Скор:      {sig.score}/8")
            print(f"  OI 1ч:     {sig.oi_change_pct:+.2f}%")
            print(f"  Funding:   {sig.funding_rate:+.4f}%")
            print(f"  Ликвидации: ${sig.liq_usdt/1e3:.0f}K")
            print(f"\nСигналы:")
            for s in sig.signals:
                print(f"  ✅ {s}")
        else:
            print("  Сигналов нет")
        conn.close()

    # ── Статус ──────────────────────────────
    elif args.status:
        print_oi_status(conn)
        conn.close()

    # ── Один прогон ─────────────────────────
    elif args.once:
        run_oi_scan(conn, logger, cfg)
        print_oi_status(conn)
        conn.close()

    # ── Демон ───────────────────────────────
    else:
        logger.info(f"OI Bot запущен. Интервал: {cfg['check_interval_min']} мин.")
        logger.info(f"Монеты: Bybit {cfg['top_symbols_bybit']} + Binance {cfg['top_symbols_binance']}")
        logger.info("Ctrl+C для остановки\n")

        try:
            while True:
                run_oi_scan(conn, logger, cfg)
                time.sleep(cfg["check_interval_min"] * 60)
        except KeyboardInterrupt:
            logger.info("OI Bot остановлен.")
            conn.close()
