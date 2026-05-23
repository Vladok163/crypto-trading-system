"""
╔══════════════════════════════════════════════════════════╗
║   TRACKER.PY — трекер открытых сделок                    ║
║                                                          ║
║  Что делает:                                             ║
║    • Каждые N минут проверяет все открытые сделки в БД   ║
║    • Загружает свежие свечи по каждой монете             ║
║    • Закрывает если: достигла TP, выбила SL, таймаут     ║
║    • Пишет max_profit и max_drawdown за время удержания  ║
║    • Пишет результат в results через db.close_trade()    ║
║    • Шлёт уведомление в Telegram при закрытии            ║
║                                                          ║
║  Логика закрытия:                                        ║
║    TP hit   → цена достигла take_profit                  ║
║    SL hit   → цена пробила stop_loss                     ║
║    Timeout  → прошло MAX_CANDLES свечей без результата   ║
║    Trailing → трейлинг стоп подтянулся и закрыл          ║
╚══════════════════════════════════════════════════════════╝
"""

import sys
import time
import logging
from datetime import datetime, timezone, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import requests
from apscheduler.schedulers.blocking import BlockingScheduler

sys.path.insert(0, str(Path(__file__).parent))
from database import DB

# ─────────────────────────────────────────────
#  КОНФИГУРАЦИЯ
# ─────────────────────────────────────────────

TRACKER_CFG = {
    # Расписание
    "check_interval_minutes": 5,

    # Таймаут — закрыть сделку если нет результата за N свечей
    "max_candles": {
        "1m":  60,    # 1ч на 1м
        "3m":  60,    # 3ч на 3м
        "5m":  48,    # 4ч на 5м
        "15m": 32,    # 8ч на 15м
        "30m": 24,    # 12ч на 30м
        "1h":  24,    # 24ч на 1ч
        "4h":  14,    # ~2 суток на 4ч
    },
    "default_max_candles": 48,

    # Трейлинг стоп
    "trailing_enabled":    True,
    "trailing_activation": 0.5,   # активируется когда прошли 50% пути к TP
    "trailing_distance":   0.3,   # стоп на расстоянии 30% от ATR от максимума

    # Telegram (заполни свои данные)
    "telegram_token": "",         # вставь токен бота
    "telegram_chat_id": "",       # вставь chat_id

    # Логирование
    "log_file":  "tracker_log.txt",
    "log_level": "INFO",
}

BINANCE_FUTURES = "https://fapi.binance.com/fapi/v1"


# ─────────────────────────────────────────────
#  ЛОГИРОВАНИЕ
# ─────────────────────────────────────────────

def setup_logger(log_file: str, level: str) -> logging.Logger:
    logger = logging.getLogger("tracker")
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    fmt = logging.Formatter(
        "%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)
    ch = logging.StreamHandler()
    ch.setFormatter(fmt)
    logger.addHandler(ch)
    return logger


# ─────────────────────────────────────────────
#  BINANCE API
# ─────────────────────────────────────────────

def get_klines(symbol: str, interval: str,
               limit: int = 100) -> pd.DataFrame | None:
    try:
        r = requests.get(
            f"{BINANCE_FUTURES}/klines",
            params={"symbol": symbol, "interval": interval, "limit": limit},
            timeout=10,
        )
        if r.status_code != 200:
            return None
        raw = r.json()
        if not raw or isinstance(raw, dict):
            return None
        df = pd.DataFrame(raw, columns=[
            "ts","Open","High","Low","Close","Volume",
            "cts","qvol","trades","tbb","tbq","ign"
        ])
        df["ts"] = pd.to_datetime(df["ts"], unit="ms")
        df = df.set_index("ts")
        for c in ["Open","High","Low","Close","Volume"]:
            df[c] = df[c].astype(float)
        return df
    except Exception:
        return None


def get_current_price(symbol: str) -> float | None:
    """Текущая цена без загрузки свечей."""
    try:
        r = requests.get(
            f"{BINANCE_FUTURES}/ticker/price",
            params={"symbol": symbol},
            timeout=5,
        )
        if r.status_code == 200:
            return float(r.json()["price"])
    except Exception:
        pass
    return None


def calc_atr(df: pd.DataFrame, period: int = 14) -> float:
    high, low, close = df["High"], df["Low"], df["Close"]
    tr = pd.concat([
        high - low,
        (high - close.shift()).abs(),
        (low  - close.shift()).abs(),
    ], axis=1).max(axis=1)
    val = tr.rolling(period).mean().iloc[-1]
    return float(val) if not np.isnan(val) else 0.0


# ─────────────────────────────────────────────
#  TELEGRAM
# ─────────────────────────────────────────────

def send_telegram(token: str, chat_id: str, text: str) -> bool:
    """Отправить сообщение в Telegram."""
    if not token or not chat_id:
        return False
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": text,
                  "parse_mode": "HTML"},
            timeout=10,
        )
        return r.status_code == 200
    except Exception:
        return False


def build_close_message(trade: dict, exit_price: float,
                         exit_reason: str, pnl_pct: float,
                         pnl_r: float) -> str:
    """Формирует Telegram-сообщение о закрытии сделки."""
    icons = {
        "target_hit": "🎯",
        "stop_hit":   "🛑",
        "trailing":   "📍",
        "expired":    "⏰",
    }
    outcomes = {
        "target_hit": "ЦЕЛЬ ДОСТИГНУТА",
        "stop_hit":   "СТОП ВЫБИТ",
        "trailing":   "ТРЕЙЛИНГ СТОП",
        "expired":    "ТАЙМАУТ",
    }
    sign   = "+" if pnl_pct >= 0 else ""
    icon   = icons.get(exit_reason, "📌")
    result = outcomes.get(exit_reason, exit_reason.upper())
    emoji  = "🟢" if pnl_pct >= 0 else "🔴"
    dir_txt = "LONG" if trade["direction"] == "long" else "SHORT"

    return (
        f"{icon} <b>{result}</b>\n\n"
        f"{emoji} <b>{trade['symbol']}</b> {dir_txt} [{trade['timeframe']}]\n"
        f"Вход:    <code>{trade['entry_price']}</code>\n"
        f"Выход:   <code>{exit_price}</code>\n"
        f"P&L:     <b>{sign}{pnl_pct:.2f}%</b> "
        f"({sign}{pnl_r:.2f}R)\n"
        f"Свечей:  {trade.get('candles_held', '?')}\n"
        f"#paper {'✅' if trade.get('is_paper') else '💰'}"
    )


# ─────────────────────────────────────────────
#  ЛОГИКА ТРЕЙЛИНГ СТОПА
# ─────────────────────────────────────────────

class TrailingStopManager:
    """
    Управляет трейлинг стопами для открытых сделок.
    Хранит состояние в памяти (сбрасывается при перезапуске).
    """

    def __init__(self):
        # trade_id → {"trail_stop": float, "max_price": float, "activated": bool}
        self._state: dict[int, dict] = {}

    def update(self, trade: dict, current_price: float,
               atr: float, cfg: dict) -> float | None:
        """
        Обновляет трейлинг стоп.
        Возвращает новый уровень стопа или None если ещё не активирован.
        """
        if not cfg["trailing_enabled"]:
            return None

        tid = trade["id"]
        ep  = trade["entry_price"]
        tp  = trade["take_profit"]
        sl  = trade["stop_loss"]
        direction = trade["direction"]

        # Расстояние трейлинга = N × ATR
        trail_dist = atr * cfg["trailing_distance"] if atr > 0 else abs(ep - sl) * 0.3

        if tid not in self._state:
            self._state[tid] = {
                "max_price": current_price,
                "trail_stop": None,
                "activated": False,
            }

        state = self._state[tid]

        if direction == "long":
            # Обновляем максимум
            state["max_price"] = max(state["max_price"], current_price)
            progress = (current_price - ep) / (tp - ep) if (tp - ep) > 0 else 0

            # Активируем трейлинг когда прошли X% пути к TP
            if progress >= cfg["trailing_activation"] and not state["activated"]:
                state["activated"] = True
                state["trail_stop"] = state["max_price"] - trail_dist

            if state["activated"]:
                new_stop = state["max_price"] - trail_dist
                state["trail_stop"] = max(
                    state.get("trail_stop", new_stop), new_stop
                )
                return state["trail_stop"]

        else:  # short
            state["max_price"] = min(state["max_price"], current_price)
            progress = (ep - current_price) / (ep - tp) if (ep - tp) > 0 else 0

            if progress >= cfg["trailing_activation"] and not state["activated"]:
                state["activated"] = True
                state["trail_stop"] = state["max_price"] + trail_dist

            if state["activated"]:
                new_stop = state["max_price"] + trail_dist
                state["trail_stop"] = min(
                    state.get("trail_stop", new_stop), new_stop
                )
                return state["trail_stop"]

        return None

    def clear(self, trade_id: int):
        self._state.pop(trade_id, None)


# ─────────────────────────────────────────────
#  ПРОВЕРКА ОДНОЙ СДЕЛКИ
# ─────────────────────────────────────────────

def check_trade(trade: dict, df: pd.DataFrame,
                trailing: TrailingStopManager,
                cfg: dict) -> dict | None:
    """
    Проверяет одну открытую сделку по свежим свечам.

    Возвращает словарь с решением или None если сделка остаётся открытой:
    {
        "exit_price":    float,
        "exit_reason":   str,
        "candles_held":  int,
        "max_profit_pct": float,
        "max_drawdown_pct": float,
    }
    """
    direction  = trade["direction"]
    entry      = trade["entry_price"]
    tp         = trade["take_profit"]
    sl         = trade["stop_loss"]
    # Парсим время входа и приводим к единому типу с индексом df
    entry_time = pd.Timestamp(trade["entry_time"])
    # df.index может быть timezone-aware или naive — нормализуем
    if df.index.tz is not None:
        # индекс timezone-aware → приводим entry_time к UTC
        entry_time = entry_time.tz_localize("UTC") if entry_time.tzinfo is None else entry_time.tz_convert("UTC")
    else:
        # индекс timezone-naive → убираем tz из entry_time
        entry_time = entry_time.tz_localize(None) if entry_time.tzinfo is not None else entry_time
    tf         = trade["timeframe"]
    atr        = calc_atr(df)

    # Отсекаем свечи которые были до входа
    df_after = df[df.index >= entry_time].copy()

    # Считаем реальное количество свечей через время
    # (df может содержать только последние 200 свечей)
    tf_minutes = {"1m":1,"3m":3,"5m":5,"15m":15,"30m":30,
                  "1h":60,"2h":120,"4h":240,"1d":1440}
    tf_min = tf_minutes.get(tf, 60)
    import datetime as _dt
    now_utc = _dt.datetime.now(_dt.timezone.utc)
    entry_ts = entry_time
    if hasattr(entry_ts, "tzinfo") and entry_ts.tzinfo is None:
        entry_ts = entry_ts.replace(tzinfo=_dt.timezone.utc)
    elif not hasattr(entry_ts, "tzinfo"):
        entry_ts = _dt.datetime.fromisoformat(str(entry_ts)).replace(tzinfo=_dt.timezone.utc)
    elapsed_min = (now_utc - entry_ts).total_seconds() / 60
    candles_held_real = int(elapsed_min / tf_min)

    # Используем реальный счётчик для таймаута
    candles_held = candles_held_real if candles_held_real > len(df_after) else len(df_after)

    if df_after.empty:
        # Даже если нет свечей — проверяем таймаут
        max_candles = cfg["max_candles"].get(tf, cfg["default_max_candles"])
        if candles_held >= max_candles:
            try:
                current_price = float(df["Close"].iloc[-1])
            except Exception:
                return None
            return {
                "exit_price":   round(current_price, 8),
                "exit_reason":  "expired",
                "candles_held": candles_held,
                "max_profit_pct": 0,
                "max_drawdown_pct": 0,
            }
        return None

    max_candles  = cfg["max_candles"].get(tf, cfg["default_max_candles"])

    # Считаем max_profit и max_drawdown за всё время удержания
    sign = 1 if direction == "long" else -1
    if direction == "long":
        highs = df_after["High"]
        lows  = df_after["Low"]
        max_profit_pct  = float((highs.max() - entry) / entry * 100)
        max_drawdown_pct = float((lows.min() - entry) / entry * 100)
    else:
        highs = df_after["High"]
        lows  = df_after["Low"]
        max_profit_pct   = float((entry - lows.min()) / entry * 100)
        max_drawdown_pct = float((entry - highs.max()) / entry * 100)

    current_price = float(df_after["Close"].iloc[-1])

    # Обновляем трейлинг стоп
    trail_stop = trailing.update(trade, current_price, atr, cfg)

    # Проверяем по каждой свече (не только по Close, но и по High/Low)
    for _, candle in df_after.iterrows():
        high  = candle["High"]
        low   = candle["Low"]
        close = candle["Close"]

        if direction == "long":
            # Выбило стоп?
            eff_sl = trail_stop if (trail_stop and trail_stop > sl) else sl
            if low <= eff_sl:
                exit_px = eff_sl
                reason  = "trailing" if (trail_stop and trail_stop > sl) else "stop_hit"
                return {
                    "exit_price":      round(exit_px, 8),
                    "exit_reason":     reason,
                    "candles_held":    candles_held,
                    "max_profit_pct":  round(max_profit_pct, 3),
                    "max_drawdown_pct": round(max_drawdown_pct, 3),
                }
            # Достигли TP?
            if high >= tp:
                return {
                    "exit_price":      round(tp, 8),
                    "exit_reason":     "target_hit",
                    "candles_held":    candles_held,
                    "max_profit_pct":  round(max_profit_pct, 3),
                    "max_drawdown_pct": round(max_drawdown_pct, 3),
                }

        else:  # short
            eff_sl = trail_stop if (trail_stop and trail_stop < sl) else sl
            if high >= eff_sl:
                exit_px = eff_sl
                reason  = "trailing" if (trail_stop and trail_stop < sl) else "stop_hit"
                return {
                    "exit_price":      round(exit_px, 8),
                    "exit_reason":     reason,
                    "candles_held":    candles_held,
                    "max_profit_pct":  round(max_profit_pct, 3),
                    "max_drawdown_pct": round(max_drawdown_pct, 3),
                }
            if low <= tp:
                return {
                    "exit_price":      round(tp, 8),
                    "exit_reason":     "target_hit",
                    "candles_held":    candles_held,
                    "max_profit_pct":  round(max_profit_pct, 3),
                    "max_drawdown_pct": round(max_drawdown_pct, 3),
                }

    # Таймаут — прошло слишком много свечей
    if candles_held >= max_candles:
        return {
            "exit_price":      round(current_price, 8),
            "exit_reason":     "expired",
            "candles_held":    candles_held,
            "max_profit_pct":  round(max_profit_pct, 3),
            "max_drawdown_pct": round(max_drawdown_pct, 3),
        }

    return None  # сделка остаётся открытой


# ─────────────────────────────────────────────
#  ОСНОВНОЙ ПРОГОН ТРЕКЕРА
# ─────────────────────────────────────────────

def run_tracker(db: DB, logger: logging.Logger,
                trailing: TrailingStopManager,
                cfg: dict = TRACKER_CFG) -> dict:
    """
    Один прогон трекера: проверяет все открытые сделки.
    Возвращает статистику прогона.
    """
    open_trades = db.get_open_trades()
    if not open_trades:
        logger.debug("Трекер: открытых сделок нет")
        return {"checked": 0, "closed": 0, "still_open": 0}

    logger.info(f"Трекер: проверяю {len(open_trades)} открытых сделок")

    # ── Синхронизация LIVE позиций с Bybit ───────────────────
    live_trades = [t for t in open_trades if not t.get("is_paper", True)]
    if live_trades:
        try:
            import os, sys
            sys.path.insert(0, str(__import__("pathlib").Path(__file__).parent))
            from bybit_order import BybitOrderClient
            from main import SYSTEM_CFG
            ak = SYSTEM_CFG.get("bybit_api_key") or os.environ.get("BYBIT_API_KEY", "")
            sk = SYSTEM_CFG.get("bybit_api_secret") or os.environ.get("BYBIT_API_SECRET", "")
            if ak and sk:
                bybit = BybitOrderClient(ak, sk, logger=logger)
                real_pos = {p["symbol"]: p for p in bybit.get_positions()}

                for lt in live_trades:
                    sym = lt["symbol"]
                    if sym in real_pos:
                        continue  # ещё открыта — пропускаем

                    # Позиция закрылась на Bybit — узнаём цену
                    exit_px = float(lt["entry_price"])
                    try:
                        hist = bybit._get("/v5/execution/list", {
                            "category": "linear", "symbol": sym, "limit": "5"
                        })
                        if hist.get("retCode") == 0 and hist["result"]["list"]:
                            exit_px = float(hist["result"]["list"][0]["execPrice"])
                    except Exception:
                        pass

                    sign    = 1 if lt["direction"] == "long" else -1
                    pnl_pct = (exit_px - lt["entry_price"]) / lt["entry_price"] * sign * 100
                    sl_dist = abs(lt["entry_price"] - lt["stop_loss"])
                    pnl_r   = pnl_pct / 100 * lt["entry_price"] / sl_dist if sl_dist > 0 else 0

                    db.close_trade(
                        trade_id    = lt["id"],
                        exit_price  = exit_px,
                        exit_reason = "bybit_closed",
                        candles_held = 0,
                    )
                    logger.info(
                        f"  💰 LIVE закрыта #{lt['id']} {sym} "
                        f"[bybit_closed] P&L={pnl_pct:+.2f}% R={pnl_r:+.2f}"
                    )
                    # Telegram уведомление
                    icon  = "🟢" if pnl_r > 0 else "🔴"
                    sign_s = "+" if pnl_r > 0 else ""
                    reason_txt = "🎯 ЦЕЛЬ / ТРЕЙЛИНГ" if pnl_r > 0 else "🛑 СТОП ВЫБИТ"
                    msg = (
                        f"{icon} <b>{reason_txt}</b> 💰 LIVE\n\n"
                        f"<b>{sym}</b> "
                        f"{'LONG' if lt['direction']=='long' else 'SHORT'} "
                        f"[{lt.get('timeframe','?')}]\n"
                        f"Вход:  <code>{lt['entry_price']:.6g}</code>\n"
                        f"Выход: <code>{exit_px:.6g}</code>\n"
                        f"P&L:   <b>{sign_s}{pnl_pct:.2f}%</b> ({sign_s}{pnl_r:.2f}R)\n"
                        f"#live #bybit"
                    )
                    send_telegram(
                        cfg.get("telegram_token", ""),
                        cfg.get("telegram_chat_id", ""),
                        msg,
                    )
        except Exception as e:
            logger.warning(f"Live sync ошибка: {e}")
    # ─────────────────────────────────────────────────────────

    closed = 0
    errors = 0

    for trade in open_trades:
        tid    = trade["id"]
        symbol = trade["symbol"]
        tf     = trade["timeframe"]

        try:
            df = get_klines(symbol, tf, limit=200)
            time.sleep(0.05)

            if df is None or df.empty:
                logger.warning(f"  #{tid} {symbol}: нет данных свечей")
                continue

            decision = check_trade(trade, df, trailing, cfg)

            if decision is None:
                # Сделка жива — логируем текущий P&L
                ep    = trade["entry_price"]
                price = float(df["Close"].iloc[-1])
                sign  = 1 if trade["direction"] == "long" else -1
                pnl   = (price - ep) / ep * sign * 100
                trail = trailing._state.get(tid, {})
                trail_info = (
                    f"  trail={trail['trail_stop']:.6f}"
                    if trail.get("activated") else ""
                )
                logger.debug(
                    f"  #{tid} {symbol} {tf} "
                    f"{'↑' if trade['direction']=='long' else '↓'} "
                    f"open  price={price:.6f}  "
                    f"pnl={pnl:+.2f}%{trail_info}"
                )
                continue

            # Закрываем сделку
            exit_px = decision["exit_price"]
            reason  = decision["exit_reason"]
            candles = decision["candles_held"]

            db.close_trade(
                trade_id          = tid,
                exit_price        = exit_px,
                exit_reason       = reason,
                candles_held      = candles,
                max_profit_pct    = decision["max_profit_pct"],
                max_drawdown_pct  = decision["max_drawdown_pct"],
            )
            trailing.clear(tid)

            # Считаем P&L для лога
            ep    = trade["entry_price"]
            sign  = 1 if trade["direction"] == "long" else -1
            pnl_pct = (exit_px - ep) / ep * sign * 100
            risk    = abs(ep - trade["stop_loss"])
            pnl_r   = (pnl_pct / 100 * ep / risk) if risk > 0 else 0

            icons = {
                "target_hit": "🎯",
                "stop_hit":   "🛑",
                "trailing":   "📍",
                "expired":    "⏰",
            }
            icon = icons.get(reason, "📌")
            logger.info(
                f"  {icon} #{tid} {symbol:<14} {tf:<5} "
                f"{'↑' if trade['direction']=='long' else '↓'} "
                f"CLOSED [{reason}]  "
                f"exit={exit_px}  "
                f"P&L={pnl_pct:+.2f}% ({pnl_r:+.2f}R)  "
                f"свечей={candles}"
            )

            # Telegram
            msg = build_close_message(trade, exit_px, reason, pnl_pct, pnl_r)
            send_telegram(
                cfg.get("telegram_token", ""),
                cfg.get("telegram_chat_id", ""),
                msg,
            )

            closed += 1

        except Exception as e:
            errors += 1
            logger.error(f"  #{tid} {symbol}: ошибка — {e}", exc_info=False)

    still_open = len(open_trades) - closed - errors
    if closed > 0 or len(open_trades) > 3:
        logger.info(
            f"Трекер: проверено={len(open_trades)}  "
            f"закрыто={closed}  "
            f"открыто={still_open}  "
            f"ошибок={errors}"
        )

    # Обновляем дневную статистику если что-то закрыли
    if closed > 0:
        try:
            db.update_daily_stats()
        except Exception:
            pass

    return {
        "checked":    len(open_trades),
        "closed":     closed,
        "still_open": still_open,
        "errors":     errors,
    }


# ─────────────────────────────────────────────
#  ПЛАНИРОВЩИК
# ─────────────────────────────────────────────

class TrackerDaemon:
    """Демон-трекер. Запускается по расписанию."""

    def __init__(self, db: DB, logger: logging.Logger,
                 cfg: dict = TRACKER_CFG):
        self.db        = db
        self.logger    = logger
        self.cfg       = cfg
        self.trailing  = TrailingStopManager()
        self.scheduler = BlockingScheduler(timezone="UTC")

    def _job(self):
        try:
            run_tracker(self.db, self.logger, self.trailing, self.cfg)
        except Exception as e:
            self.logger.error(f"Ошибка в задаче трекера: {e}", exc_info=True)

    def start(self):
        interval = self.cfg["check_interval_minutes"]
        self.logger.info(f"Трекер запущен. Интервал проверки: каждые {interval} мин.")
        self.logger.info("Нажми Ctrl+C для остановки.\n")

        self.scheduler.add_job(
            self._job,
            trigger  = "interval",
            minutes  = interval,
            id       = "tracker_job",
            next_run_time = datetime.now(timezone.utc) + timedelta(seconds=3),
        )
        try:
            self.scheduler.start()
        except KeyboardInterrupt:
            self.logger.info("Трекер остановлен.")
            self.db.close()


# ─────────────────────────────────────────────
#  ВСПОМОГАТЕЛЬНЫЕ ЗАПРОСЫ К БД
# ─────────────────────────────────────────────

def print_open_trades(db: DB):
    """Показать все открытые сделки с текущим P&L."""
    trades = db.get_open_trades()
    if not trades:
        print("\n  Открытых сделок нет.\n")
        return

    print(f"\n{'═'*65}")
    print(f"  ОТКРЫТЫЕ СДЕЛКИ: {len(trades)}")
    print(f"{'═'*65}")

    for t in trades:
        price = get_current_price(t["symbol"])
        if price:
            sign  = 1 if t["direction"] == "long" else -1
            pnl   = (price - t["entry_price"]) / t["entry_price"] * sign * 100
            pnl_s = f"{pnl:+.2f}%"
        else:
            pnl_s = "н/д"

        dir_icon = "↑" if t["direction"] == "long" else "↓"
        paper    = "[paper]" if t["is_paper"] else "[LIVE] "
        print(
            f"  #{t['id']:<5} {t['symbol']:<14} {t['timeframe']:<5} "
            f"{dir_icon} {paper}  "
            f"вход={t['entry_price']}  "
            f"TP={t['take_profit']}  SL={t['stop_loss']}  "
            f"P&L={pnl_s}"
        )
    print(f"{'─'*65}\n")


def print_recent_results(db: DB, n: int = 10):
    """Показать последние N закрытых сделок."""
    rows = db.conn.execute(f"""
        SELECT r.*, t.entry_price, t.exit_price, t.exit_reason,
               t.candles_held, t.direction, t.timeframe
        FROM results r JOIN trades t ON r.trade_id = t.id
        ORDER BY r.exit_time DESC LIMIT {n}
    """).fetchall()

    if not rows:
        print("\n  Закрытых сделок нет.\n")
        return

    print(f"\n{'═'*65}")
    print(f"  ПОСЛЕДНИЕ {n} СДЕЛОК")
    print(f"{'═'*65}")

    icons = {"win": "✅", "loss": "❌", "breakeven": "➖"}
    reason_icons = {
        "target_hit": "🎯", "stop_hit": "🛑",
        "trailing":   "📍", "expired":  "⏰",
    }
    for r in rows:
        r = dict(r)
        icon  = icons.get(r["outcome"], "❓")
        ri    = reason_icons.get(r.get("exit_reason",""), "📌")
        dir_i = "↑" if r["direction"] == "long" else "↓"
        print(
            f"  {icon} #{r['trade_id']:<5} {r['symbol']:<12} "
            f"{r['timeframe']:<5} {dir_i}  "
            f"{ri} {r.get('exit_reason','?'):<12}  "
            f"P&L={r['pnl_pct']:+.2f}%  "
            f"R={r['pnl_r']:+.2f}  "
            f"свечей={r.get('candles_held','?')}"
        )

    stats = db.get_stats()
    print(f"{'─'*65}")
    print(
        f"  Всего: {stats['total']}  "
        f"WR={stats['winrate_%']}%  "
        f"avgR={stats['avg_r']}  "
        f"totalR={stats['total_r']}  "
        f"PF={stats['profit_factor']}"
    )
    print(f"{'─'*65}\n")


# ─────────────────────────────────────────────
#  ТОЧКА ВХОДА
# ─────────────────────────────────────────────

if __name__ == "__main__":
    import argparse, tempfile, os

    p = argparse.ArgumentParser(description="Трекер открытых сделок")
    p.add_argument("--db",       default="trading.db", help="Путь к БД")
    p.add_argument("--interval", type=int,
                   default=TRACKER_CFG["check_interval_minutes"],
                   help="Интервал проверки (минут)")
    p.add_argument("--once",     action="store_true",
                   help="Один прогон и выйти")
    p.add_argument("--status",   action="store_true",
                   help="Показать открытые сделки и выйти")
    p.add_argument("--results",  action="store_true",
                   help="Показать последние результаты и выйти")
    p.add_argument("--demo",     action="store_true",
                   help="Запустить демо с тестовыми сделками")
    args = p.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%H:%M:%S",
    )
    logger = logging.getLogger("tracker")
    cfg    = TRACKER_CFG.copy()
    cfg["check_interval_minutes"] = args.interval

    # ── Демо-режим ──────────────────────────────────────
    if args.demo:
        print("\n" + "═"*55)
        print("  ДЕМО ТРЕКЕРА")
        print("═"*55)
        tmp = tempfile.mktemp(suffix=".db")
        try:
            db = DB(tmp)
            trailing = TrailingStopManager()

            # Добавляем сигналы и сделки
            s1 = db.add_signal("BTCUSDT","5m","Флаг/Вымпел","bull",79000,
                               resistance=79500, support=78000,
                               target=82000, stop_level=77500,
                               rsi=52, volume_ratio=1.8, score=3.8,
                               impulse_pct=14, compression_pct=55,
                               vol_declining=True)
            s2 = db.add_signal("SOLUSDT","15m","Симметричный треугольник","bear",148,
                               resistance=150, support=145,
                               target=138, stop_level=152,
                               rsi=62, volume_ratio=1.5, score=3.5,
                               impulse_pct=10, compression_pct=40,
                               vol_declining=True)

            # Открываем бумажные сделки с временем входа в прошлом
            entry_time_past = (
                datetime.now(timezone.utc) - timedelta(hours=2)
            ).strftime("%Y-%m-%d %H:%M:%S")

            t1 = db.open_trade(s1, "BTCUSDT","5m","long",
                               79200, 77500, 82000, is_paper=True)
            t2 = db.open_trade(s2, "SOLUSDT","15m","short",
                               149.5, 152, 138, is_paper=True)

            # Патчим время входа на прошлое чтобы трекер видел свечи
            db.conn.execute(
                "UPDATE trades SET entry_time=? WHERE id IN (?,?)",
                (entry_time_past, t1, t2)
            )
            db.conn.commit()

            print(f"\n  Создано сделок: 2")
            print_open_trades(db)

            print("  Запускаю один прогон трекера...")
            print("  (Нужна сеть Binance — без неё покажет 'нет данных')\n")

            stats = run_tracker(db, logger, trailing, cfg)
            print(f"\n  Результат: {stats}")

            print_recent_results(db, n=5)
            db.close()
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)
        print("Демо завершено ✓\n")

    # ── Статус открытых сделок ───────────────────────
    elif args.status:
        db = DB(args.db)
        print_open_trades(db)
        db.close()

    # ── Последние результаты ─────────────────────────
    elif args.results:
        db = DB(args.db)
        print_recent_results(db, n=20)
        db.close()

    # ── Один прогон ──────────────────────────────────
    elif args.once:
        db       = DB(args.db)
        trailing = TrailingStopManager()
        run_tracker(db, logger, trailing, cfg)
        print_open_trades(db)
        db.close()

    # ── Демон (по умолчанию) ─────────────────────────
    else:
        db     = DB(args.db)
        daemon = TrackerDaemon(db, logger, cfg)
        daemon.start()