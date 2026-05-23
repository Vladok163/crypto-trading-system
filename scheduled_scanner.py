"""
╔══════════════════════════════════════════════════════════╗
║   SCHEDULED_SCANNER.PY — плановый сканер паттернов       ║
║                                                          ║
║  Что делает:                                             ║
║    • Запускается автоматически по расписанию             ║
║    • Сканирует топ-N монет Binance Futures               ║
║    • Ищет паттерны: флаг, вымпел, клин, треугольник      ║
║    • Дедублирует — не пишет одно и то же дважды          ║
║    • Сохраняет найденные сигналы в trading.db            ║
║    • Логирует всё в scan_log.txt                         ║
║                                                          ║
║  Запуск:                                                 ║
║    python scheduled_scanner.py            # запуск демона ║
║    python scheduled_scanner.py --once     # один прогон   ║
║    python scheduled_scanner.py --top 50   # топ-50 монет  ║
║    python scheduled_scanner.py --tf 15m   # таймфрейм     ║
║    python scheduled_scanner.py --interval 10  # каждые 10м║
╚══════════════════════════════════════════════════════════╝
"""

import argparse
import logging
import sys
import time
import json
from datetime import datetime, timezone, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import requests
from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.schedulers.background import BackgroundScheduler

# ─── импортируем нашу БД ─────────────────────────────────
sys.path.insert(0, str(Path(__file__).parent))
from database import DB

# ─────────────────────────────────────────────
#  КОНФИГУРАЦИЯ
# ─────────────────────────────────────────────

CONFIG = {
    # Расписание
    "scan_interval_minutes": 15,        # как часто сканировать
    "top_symbols":           100,       # сколько топ-монет брать

    # Таймфреймы для сканирования (можно несколько)
    "timeframes": ["5m", "15m"],

    # Параметры паттернов (берутся из БД при старте, здесь — дефолты)
    "resistance_period":    20,
    "breakout_pct":         0.002,
    "volume_multiplier":    1.3,
    "volume_avg_period":    20,
    "rsi_period":           14,
    "rsi_overbought":       72,
    "impulse_min_pct":      5.0,
    "compression_min_pct":  10.0,
    "consol_window_min":    15,
    "consol_window_max":    40,

    # Дедупликация — не сохранять сигнал по той же монете
    # на том же ТФ если с последнего прошло менее X минут
    "dedup_minutes":        60,

    # Минимальный score для сохранения в БД
    "min_score_to_save":    2.5,
    "min_sl_pct":           1.5,        # мин. стоп от цены в % абсолютно
    "sl_atr_mult":          1.5,        # стоп мин 1.5×ATR (защита от шума)
    "min_rr":               2.0,        # мин. RR сигнала

    # Логирование
    "log_file":             "scan_log.txt",
    "log_level":            "INFO",
}

BINANCE_FUTURES = "https://fapi.binance.com/fapi/v1"


# ─────────────────────────────────────────────
#  ЛОГИРОВАНИЕ
# ─────────────────────────────────────────────

def setup_logger(log_file: str, level: str) -> logging.Logger:
    logger = logging.getLogger("scanner")
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))

    fmt = logging.Formatter(
        "%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )
    # В файл
    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)
    # В консоль
    ch = logging.StreamHandler()
    ch.setFormatter(fmt)
    logger.addHandler(ch)
    return logger


# ─────────────────────────────────────────────
#  BINANCE API
# ─────────────────────────────────────────────

# ─────────────────────────────────────────────
#  BINANCE + BYBIT — оба источника параллельно
# ─────────────────────────────────────────────

BYBIT_API = "https://api.bybit.com"

def _symbols_binance(n: int) -> list[str]:
    """Топ N монет с Binance Futures."""
    try:
        r = requests.get(f"{BINANCE_FUTURES}/ticker/24hr", timeout=10)
        r.raise_for_status()
        data = r.json()
        usdt = [x for x in data
                if x["symbol"].endswith("USDT")
                and not x["symbol"].startswith("1000000")]
        usdt.sort(key=lambda x: float(x.get("quoteVolume", 0)), reverse=True)
        symbols = [x["symbol"] for x in usdt[:n]]
        return [(s, "binance") for s in symbols]
    except Exception:
        return []


def _symbols_bybit(n: int) -> list[str]:
    """Топ N монет с Bybit Futures."""
    try:
        r = requests.get(
            f"{BYBIT_API}/v5/market/tickers",
            params={"category": "linear"},
            timeout=10,
        )
        r.raise_for_status()
        data = r.json()
        tickers = data["result"]["list"]
        usdt = [t for t in tickers
                if t["symbol"].endswith("USDT")
                and float(t.get("turnover24h", 0)) > 0]
        usdt.sort(key=lambda x: float(x.get("turnover24h", 0)), reverse=True)
        symbols = [t["symbol"] for t in usdt[:n]]
        return [(s, "bybit") for s in symbols]
    except Exception:
        return []


def get_top_symbols(n: int) -> list[tuple[str, str]]:
    """
    Возвращает топ N монет с Binance + топ N с Bybit.
    Каждый элемент: (symbol, exchange)
    Дублирующиеся символы берутся с обеих бирж (разные данные).
    """
    binance = _symbols_binance(n)
    bybit   = _symbols_bybit(n)

    # Объединяем: сначала монеты которые есть на обеих биржах,
    # потом уникальные для каждой
    b_syms  = {s for s, _ in binance}
    by_syms = {s for s, _ in bybit}
    both    = b_syms & by_syms   # есть на обеих

    result = []
    # Сначала монеты с обеих бирж (приоритет — больше данных)
    for s, ex in binance:
        if s in both:
            result.append((s, "binance"))
    for s, ex in bybit:
        if s in both:
            result.append((s, "bybit"))
    # Потом уникальные
    for s, ex in binance:
        if s not in both:
            result.append((s, "binance"))
    for s, ex in bybit:
        if s not in both:
            result.append((s, "bybit"))

    return result


def _klines_binance(symbol: str, interval: str,
                     limit: int) -> pd.DataFrame | None:
    """Свечи с Binance Futures."""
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
            "close_ts","quote_vol","trades","tbb","tbq","ignore"
        ])
        df["ts"] = pd.to_datetime(df["ts"], unit="ms", utc=True)
        df = df.set_index("ts")
        for col in ["Open","High","Low","Close","Volume"]:
            df[col] = df[col].astype(float)
        return df
    except Exception:
        return None


def _klines_bybit(symbol: str, interval: str,
                   limit: int) -> pd.DataFrame | None:
    """Свечи с Bybit Futures."""
    TF = {"1m":"1","3m":"3","5m":"5","15m":"15",
          "30m":"30","1h":"60","4h":"240","1d":"D"}
    bybit_tf = TF.get(interval, interval.replace("m",""))
    try:
        r = requests.get(
            f"{BYBIT_API}/v5/market/kline",
            params={"category":"linear","symbol":symbol,
                    "interval":bybit_tf,"limit":limit},
            timeout=10,
        )
        if r.status_code != 200:
            return None
        data = r.json()
        if data.get("retCode") != 0:
            return None
        rows = list(reversed(data["result"]["list"]))
        if not rows:
            return None
        df = pd.DataFrame(rows, columns=[
            "ts","Open","High","Low","Close","Volume","turnover"
        ])
        df["ts"] = pd.to_datetime(
            df["ts"].astype(float), unit="ms", utc=True
        )
        df = df.set_index("ts")
        for col in ["Open","High","Low","Close","Volume"]:
            df[col] = df[col].astype(float)
        return df[["Open","High","Low","Close","Volume"]]
    except Exception:
        return None


def get_klines(symbol: str, interval: str,
               limit: int = 200,
               exchange: str = "binance") -> pd.DataFrame | None:
    """
    Загружает свечи с нужной биржи.
    exchange: "binance" | "bybit"
    При ошибке — пробует резервный источник.
    """
    if exchange == "bybit":
        df = _klines_bybit(symbol, interval, limit)
        if df is None:
            df = _klines_binance(symbol, interval, limit)
        return df
    else:
        df = _klines_binance(symbol, interval, limit)
        if df is None:
            df = _klines_bybit(symbol, interval, limit)
        return df


# ─────────────────────────────────────────────
#  ИНДИКАТОРЫ
# ─────────────────────────────────────────────

def calc_rsi(series: pd.Series, period: int = 14) -> float:
    delta    = series.diff()
    gain     = delta.clip(lower=0)
    loss     = -delta.clip(upper=0)
    avg_gain = gain.ewm(com=period - 1, min_periods=period).mean()
    avg_loss = loss.ewm(com=period - 1, min_periods=period).mean()
    rs       = avg_gain / avg_loss.replace(0, np.nan)
    rsi      = (100 - 100 / (1 + rs)).iloc[-1]
    return round(float(rsi), 1) if not np.isnan(rsi) else 50.0


def find_impulse(close: pd.Series, cfg: dict) -> dict | None:
    """Ищет лучший импульс перед консолидацией, перебирая окна."""
    best = None
    for cw in range(cfg["consol_window_min"], cfg["consol_window_max"] + 1, 5):
        lookback = 30
        if len(close) < lookback + cw:
            continue
        pre = close.iloc[-(lookback + cw):-cw]
        if len(pre) < 5:
            continue
        pct = (pre.iloc[-1] - pre.iloc[0]) / pre.iloc[0] * 100
        if abs(pct) < cfg["impulse_min_pct"]:
            continue
        if best is None or abs(pct) > abs(best["impulse_pct"]):
            best = {
                "direction":     "bull" if pct > 0 else "bear",
                "impulse_pct":   round(abs(pct), 2),
                "impulse_from":  round(float(pre.iloc[0]), 8),
                "impulse_to":    round(float(pre.iloc[-1]), 8),
                "consol_window": cw,
            }
    return best


def analyze_consolidation(high: pd.Series, low: pd.Series,
                           volume: pd.Series, window: int,
                           cfg: dict) -> dict | None:
    """Анализирует последние window свечей на паттерн консолидации."""
    if len(high) < window:
        return None
    h = high.iloc[-window:]
    l = low.iloc[-window:]
    v = volume.iloc[-window:]
    x = np.arange(len(h))

    h_slope, h_int = np.polyfit(x, h.values, 1)
    l_slope, l_int = np.polyfit(x, l.values, 1)

    range_start = float(h.iloc[0] - l.iloc[0])
    range_end   = float(h.iloc[-1] - l.iloc[-1])
    if range_start <= 0:
        return None

    compression = (range_start - range_end) / range_start
    if compression < cfg["compression_min_pct"] / 100:
        return None

    vol_declining = float(v.iloc[window//2:].mean()) < float(v.iloc[:window//2].mean())

    mid = float((h.iloc[-1] + l.iloc[-1]) / 2)
    if mid <= 0:
        return None
    hs = h_slope / mid * 100
    ls = l_slope / mid * 100

    if hs < -0.05 and ls > 0.05:
        pat, pat_en = "Симметричный треугольник", "symm_triangle"
    elif hs < -0.05 and ls < -0.05:
        if abs(hs) > abs(ls):
            pat, pat_en = "Нисходящий треугольник", "desc_triangle"
        else:
            pat, pat_en = "Нисходящий клин (бычий)", "desc_wedge_bull"
    elif hs > 0.05 and ls > 0.05:
        if abs(ls) > abs(hs):
            pat, pat_en = "Восходящий треугольник", "asc_triangle"
        else:
            pat, pat_en = "Восходящий клин (медвежий)", "asc_wedge_bear"
    elif hs < -0.05 and abs(ls) < 0.05:
        pat, pat_en = "Нисходящий треугольник", "desc_triangle"
    elif ls > 0.05 and abs(hs) < 0.05:
        pat, pat_en = "Восходящий треугольник", "asc_triangle"
    else:
        pat, pat_en = "Флаг/Вымпел", "flag"

    resist = h_int + h_slope * (len(h) - 1)
    supp   = l_int + l_slope * (len(l) - 1)
    rng    = max(resist - supp, range_end)

    return {
        "pattern":       pat,
        "pattern_en":    pat_en,
        "compression":   round(compression * 100, 1),
        "vol_declining": vol_declining,
        "resistance":    round(float(resist), 8),
        "support":       round(float(supp), 8),
        "range_now":     round(float(rng), 8),
    }


def calc_score(impulse: dict, consol: dict, rsi: float, cfg: dict) -> float:
    score = 0.0
    score += min(2.0, impulse["impulse_pct"] / 20)
    score += min(1.0, consol["compression"] / 50)
    score += 0.5 if consol["vol_declining"] else 0
    score += 1.0 if 35 < rsi < 65 else (0.5 if 30 < rsi < 70 else 0)
    score += 1.0 if consol["pattern_en"] in ("flag","symm_triangle","desc_wedge_bull") else 0.5
    return round(min(5.0, score), 2)


def breakout_direction(impulse: dict, consol: dict) -> str:
    pat = consol["pattern_en"]
    if pat == "asc_wedge_bear":  return "bear"
    if pat == "desc_wedge_bull": return "bull"
    return impulse["direction"]


def calc_targets(direction: str, consol: dict, impulse: dict) -> tuple[float, float]:
    """Возвращает (target, stop_level)."""
    imp_range = abs(impulse["impulse_to"] - impulse["impulse_from"])
    rng       = consol["range_now"]
    if direction == "bull":
        target = consol["resistance"] + imp_range * 0.5
        stop   = consol["support"] - rng * 0.3
    else:
        target = consol["support"] - imp_range * 0.5
        stop   = consol["resistance"] + rng * 0.3
    return round(target, 8), round(stop, 8)


# ─────────────────────────────────────────────
#  АНАЛИЗ ОДНОГО СИМВОЛА
# ─────────────────────────────────────────────

def analyze_symbol(symbol: str, interval: str, cfg: dict,
                   exchange: str = "binance") -> dict | None:
    """
    Полный анализ одного символа.
    Возвращает словарь с сигналом или None.
    exchange: "binance" | "bybit"
    """
    df = get_klines(symbol, interval, limit=200, exchange=exchange)
    if df is None or len(df) < 60:
        return None

    close  = df["Close"]
    high   = df["High"]
    low    = df["Low"]
    volume = df["Volume"]

    impulse = find_impulse(close, cfg)
    if impulse is None:
        return None

    cw     = impulse["consol_window"]
    consol = analyze_consolidation(high, low, volume, cw, cfg)
    if consol is None:
        return None
    if consol["pattern_en"] in ("desc_triangle", "asc_wedge_bear"):
        return None

    direction = breakout_direction(impulse, consol)

    if consol["pattern_en"] == "asc_triangle" and direction == "bear":
        return None
    if consol["pattern_en"] == "asc_triangle" and direction == "bear":
        return None
    # Нисходящий клин работает только SHORT
    if consol["pattern_en"] == "desc_wedge_bull" and direction == "bull":
        return None
    BLACKLIST = {"DOGSUSDT","UAIUSDT", "JTOUSDT", "1000DOGEUSDT"}
    if symbol in BLACKLIST:
        return None

    rsi       = calc_rsi(close, cfg["rsi_period"])

    score     = calc_score(impulse, consol, rsi, cfg)
    target, stop = calc_targets(direction, consol, impulse)

    last_price = round(float(close.iloc[-1]), 8)
    prev_price = round(float(close.iloc[-2]), 8)
    day_chg    = round((last_price - prev_price) / prev_price * 100, 2)

    # ── Фильтр качества уровней ─────────────────────────────────
    # Считаем ATR для оценки реального шума монеты
    tr = (high - low).combine(
        (high - close.shift()).abs(), max
    ).combine((low - close.shift()).abs(), max)
    atr = float(tr.rolling(14).mean().iloc[-1])
    atr_pct = atr / last_price * 100 if last_price > 0 else 0

    # 1. Стоп должен быть хотя бы 1.5×ATR — иначе шум выбьет
    #    и не менее MIN_SL_PCT% абсолютно
    MIN_SL_PCT   = cfg.get("min_sl_pct", 1.5) / 100
    min_sl_atr   = atr * cfg.get("sl_atr_mult", 1.5)
    min_sl_abs   = last_price * MIN_SL_PCT
    min_sl_dist  = max(min_sl_atr, min_sl_abs)

    sl_dist = abs(last_price - stop)
    if sl_dist < min_sl_dist:
        # Реальный уровень слишком близко — сигнал не качественный, пропускаем
        return None

    # 2. Минимальный RR
    MIN_RR = cfg.get("min_rr", 2.0)
    rr = (abs(target - last_price) / sl_dist) if sl_dist > 0 else 0
    if rr < MIN_RR:
        return None
    # ─────────────────────────────────────────────────────────────

    rng = consol["range_now"] if consol["range_now"] > 0 else 1e-9
    if direction == "bull":
        near_pct = abs(consol["resistance"] - last_price) / rng * 100
    else:
        near_pct = abs(last_price - consol["support"]) / rng * 100

    vol_ratio = float(volume.iloc[-1]) / float(
        volume.rolling(cfg["volume_avg_period"]).mean().iloc[-1]
    ) if float(volume.rolling(cfg["volume_avg_period"]).mean().iloc[-1]) > 0 else 0

    return {
        "symbol":          symbol,
        "timeframe":       interval,
        "pattern":         consol["pattern"],
        "pattern_en":      consol["pattern_en"],
        "direction":       direction,
        "price":           last_price,
        "day_chg_pct":     day_chg,
        "resistance":      consol["resistance"],
        "support":         consol["support"],
        "target":          target,
        "stop_level":      stop,
        "rsi":             rsi,
        "volume_ratio":    round(vol_ratio, 2),
        "vol_declining":   consol["vol_declining"],
        "impulse_pct":     impulse["impulse_pct"],
        "impulse_dir":     impulse["direction"],
        "compression_pct": consol["compression"],
        "near_break_pct":  round(near_pct, 1),
        "score":           score,
    }


# ─────────────────────────────────────────────
#  ДЕДУПЛИКАЦИЯ
# ─────────────────────────────────────────────

def is_duplicate(db: DB, symbol: str, timeframe: str,
                 pattern: str, dedup_minutes: int) -> bool:
    """
    Проверяет: был ли уже такой сигнал недавно?
    Не даёт спамить одним и тем же паттерном на одной монете.
    """
    cutoff = (datetime.now(timezone.utc) - timedelta(minutes=dedup_minutes)
              ).strftime("%Y-%m-%d %H:%M:%S")
    row = db.conn.execute("""
        SELECT COUNT(*) FROM signals
        WHERE symbol=? AND timeframe=? AND pattern=?
          AND signal_time > ?
          AND status NOT IN ('expired', 'rejected')
    """, (symbol, timeframe, pattern, cutoff)).fetchone()
    return row[0] > 0


# ─────────────────────────────────────────────
#  ОСНОВНОЙ ПРОГОН СКАНИРОВАНИЯ
# ─────────────────────────────────────────────

def run_scan(cfg: dict, db: DB, logger: logging.Logger,
             symbols: list[str] | None = None,
             workers: int = 4) -> list[dict]:
    """
    Один полный прогон сканера с параллельным анализом монет.
    workers: количество потоков (4 = в 4 раза быстрее)
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed
    import threading

    scan_start = datetime.now(timezone.utc)
    logger.info("=" * 55)
    logger.info(f"СКАН НАЧАТ  {scan_start.strftime('%Y-%m-%d %H:%M UTC')}")

    # Берём актуальные параметры из БД
    db_params = db.get_active_params()
    if db_params:
        cfg = {**cfg, **db_params}
        logger.info(f"Параметры: версия v{db._active_params_version()} из БД")

    # Список монет — берём с обеих бирж
    if symbols is None:
        n = cfg["top_symbols"]
        logger.info(f"Загружаю топ-{n} с Binance 🔵 + топ-{n} с Bybit 🟡...")
        symbols = get_top_symbols(n)

    binance_cnt = sum(1 for s in symbols
                      if not isinstance(s, tuple) or s[1] == "binance")
    bybit_cnt   = sum(1 for s in symbols
                      if isinstance(s, tuple) and s[1] == "bybit")
    logger.info(
        f"Сканирую {len(symbols)} монет "
        f"(🔵 Binance: {binance_cnt}  🟡 Bybit: {bybit_cnt}) "
        f"× {len(cfg['timeframes'])} ТФ  "
        f"[{workers} потоков]"
    )

    # Мьютекс для записи в БД (защита от одновременной записи)
    db_lock = threading.Lock()

    saved_signals = []
    processed     = 0
    found         = 0
    duplicates    = 0
    below_score   = 0
    errors        = 0
    counters_lock = threading.Lock()

    # Формируем задачи: (symbol, exchange, tf)
    tasks = []
    for symbol_entry in symbols:
        if isinstance(symbol_entry, tuple):
            symbol, exchange = symbol_entry
        else:
            symbol, exchange = symbol_entry, "binance"
        for tf in cfg["timeframes"]:
            tasks.append((symbol, exchange, tf))

    total_pairs = len(tasks)

    def process_task(task):
        """Обрабатывает одну монету×таймфрейм в потоке."""
        symbol, exchange, tf = task
        nonlocal processed, found, duplicates, below_score, errors

        try:
            result = analyze_symbol(symbol, tf, cfg, exchange=exchange)
            time.sleep(0.03)  # мягкий rate limit

            if result is None:
                return None

            if result["score"] < cfg["min_score_to_save"]:
                with counters_lock:
                    below_score += 1
                return None

            # Дедупликация и запись в БД — под мьютексом
            with db_lock:
                if is_duplicate(db, symbol, tf, result["pattern"],
                                cfg["dedup_minutes"]):
                    duplicates += 1
                    return None

                exch_icon = "🟡" if exchange == "bybit" else "🔵"
                signal_id = db.add_signal(
                    symbol          = symbol,
                    timeframe       = tf,
                    pattern         = result["pattern"],
                    direction       = result["direction"],
                    price           = result["price"],
                    resistance      = result["resistance"],
                    support         = result["support"],
                    target          = result["target"],
                    stop_level      = result["stop_level"],
                    rsi             = result["rsi"],
                    volume_ratio    = result["volume_ratio"],
                    score           = result["score"],
                    impulse_pct     = result["impulse_pct"],
                    compression_pct = result["compression_pct"],
                    vol_declining   = result["vol_declining"],
                    raw_json        = result,
                )
                result["signal_id"] = signal_id

            with counters_lock:
                found += 1

            fire     = " 🔥" if result["near_break_pct"] < 20 else ""
            dir_icon = "↑" if result["direction"] == "bull" else "↓"
            logger.info(
                f"  ✅ {exch_icon} #{signal_id:>4} {symbol:<14} {tf:<4} "
                f"{dir_icon} {result['pattern']:<32} "
                f"score={result['score']}  RSI={result['rsi']}"
                f"  до пробоя={result['near_break_pct']}%{fire}"
            )
            return result

        except Exception as e:
            with counters_lock:
                errors += 1
            logger.warning(f"  ⚠ {symbol} {tf}: {e}")
            return None

    # Параллельный запуск
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {executor.submit(process_task, t): t for t in tasks}
        for future in as_completed(futures):
            with counters_lock:
                processed += 1
            result = future.result()
            if result:
                saved_signals.append(result)

    # Итог прогона
    elapsed = (datetime.now(timezone.utc) - scan_start).total_seconds()
    logger.info("-" * 55)
    logger.info(
        f"СКАН ЗАВЕРШЁН за {elapsed:.1f}с  |  "
        f"Проверено: {processed}/{total_pairs}  |  "
        f"Найдено: {found}  |  "
        f"Дублей: {duplicates}  |  "
        f"Низкий score: {below_score}  |  "
        f"Ошибок: {errors}"
    )

    # Дневная статистика
    try:
        db.update_daily_stats()
    except Exception:
        pass

    return saved_signals


# ─────────────────────────────────────────────
#  ПЕЧАТЬ РЕЗУЛЬТАТОВ В КОНСОЛЬ
# ─────────────────────────────────────────────

def print_signals(signals: list[dict]):
    if not signals:
        print("\n  Сигналов не найдено.\n")
        return

    print(f"\n{'═'*60}")
    print(f"  НАЙДЕНО СИГНАЛОВ: {len(signals)}")
    print(f"{'═'*60}\n")

    # Сортировка: сначала близкие к пробою
    signals_sorted = sorted(signals, key=lambda x: x.get("near_break_pct", 999))

    for r in signals_sorted:
        dir_icon = "🟢" if r["direction"] == "bull" else "🔴"
        fire = " 🔥 БЛИЗКО К ПРОБОЮ" if r.get("near_break_pct", 100) < 20 else ""
        stars = "★" * round(r["score"]) + "☆" * (5 - round(r["score"]))
        print(f"  {dir_icon} #{r.get('signal_id','?'):<5} {r['symbol']:<14} "
              f"{r['timeframe']:<5} {stars}{fire}")
        print(f"     Паттерн:   {r['pattern']}")
        print(f"     Цена:      {r['price']}  ({'+' if r['day_chg_pct']>=0 else ''}"
              f"{r['day_chg_pct']}% сегодня)")
        print(f"     Импульс:   {r['impulse_dir'].upper()} {r['impulse_pct']}%  |  "
              f"Сжатие: {r['compression_pct']}%")
        print(f"     RSI:       {r['rsi']}  |  "
              f"Объём: {r['volume_ratio']}x  |  "
              f"Obj.падает: {'✓' if r['vol_declining'] else '✗'}")
        print(f"     Уровни:    R={r['resistance']}  S={r['support']}")
        print(f"     Цель/Стоп: {r['target']} / {r['stop_level']}")
        print(f"     До пробоя: {r.get('near_break_pct','?')}%")
        print()

    print(f"{'─'*60}\n")


# ─────────────────────────────────────────────
#  ПЛАНИРОВЩИК
# ─────────────────────────────────────────────

class ScannerDaemon:
    """
    Демон-сканер. Запускает run_scan() по расписанию
    и держит процесс живым.
    """

    def __init__(self, cfg: dict, db: DB, logger: logging.Logger,
                 symbols: list[str] | None = None):
        self.cfg     = cfg
        self.db      = db
        self.logger  = logger
        self.symbols = symbols
        self.scheduler = BlockingScheduler(timezone="UTC")

    def _job(self):
        try:
            signals = run_scan(self.cfg, self.db, self.logger, self.symbols)
            print_signals(signals)
        except Exception as e:
            self.logger.error(f"Ошибка в задаче сканирования: {e}", exc_info=True)

    def start(self):
        interval = self.cfg["scan_interval_minutes"]
        self.logger.info(f"Планировщик запущен. Интервал: каждые {interval} минут.")
        self.logger.info("Первый прогон — немедленно, затем по расписанию.")
        self.logger.info("Нажми Ctrl+C для остановки.\n")

        # Первый прогон сразу при старте
        self.scheduler.add_job(
            self._job,
            trigger="date",
            run_date=datetime.now(timezone.utc) + timedelta(seconds=2),
            id="scan_immediate",
        )
        # Затем по расписанию
        self.scheduler.add_job(
            self._job,
            trigger="interval",
            minutes=interval,
            id="scan_scheduled",
            next_run_time=datetime.now(timezone.utc) + timedelta(minutes=interval),
        )

        try:
            self.scheduler.start()
        except KeyboardInterrupt:
            self.logger.info("Остановлено пользователем (Ctrl+C).")
            self.db.close()


# ─────────────────────────────────────────────
#  ТОЧКА ВХОДА
# ─────────────────────────────────────────────

def parse_args():
    p = argparse.ArgumentParser(
        description="Плановый сканер паттернов с записью в БД",
        formatter_class=argparse.RawTextHelpFormatter,
    )
    p.add_argument("--once", action="store_true",
                   help="Запустить один прогон и выйти")
    p.add_argument("--top", type=int, default=CONFIG["top_symbols"],
                   metavar="N", help=f"Топ-N монет (по умолч. {CONFIG['top_symbols']})")
    p.add_argument("--tf", nargs="+", default=CONFIG["timeframes"],
                   metavar="TF", help="Таймфреймы (напр. --tf 5m 15m)")
    p.add_argument("--interval", type=int,
                   default=CONFIG["scan_interval_minutes"],
                   metavar="MIN", help="Интервал между сканами (минут)")
    p.add_argument("--min-score", type=float,
                   default=CONFIG["min_score_to_save"],
                   metavar="X", help="Мин. score для сохранения (0-5)")
    p.add_argument("--db", default="trading.db",
                   metavar="FILE", help="Путь к файлу БД")
    p.add_argument("--symbols", nargs="+", metavar="SYM",
                   help="Конкретные символы вместо топ-N")
    p.add_argument("--verbose", action="store_true",
                   help="Подробное логирование (DEBUG)")
    return p.parse_args()


def main():
    args   = parse_args()
    cfg    = CONFIG.copy()
    cfg["top_symbols"]           = args.top
    cfg["timeframes"]            = args.tf
    cfg["scan_interval_minutes"] = args.interval
    cfg["min_score_to_save"]     = args.min_score
    cfg["log_level"]             = "DEBUG" if args.verbose else "INFO"

    logger  = setup_logger(cfg["log_file"], cfg["log_level"])
    db      = DB(args.db)
    symbols = [s.upper() for s in args.symbols] if args.symbols else None

    logger.info("━" * 55)
    logger.info("  SCANNER DAEMON  v1.0")
    logger.info("━" * 55)
    logger.info(f"  БД:          {args.db}")
    logger.info(f"  Таймфреймы:  {cfg['timeframes']}")
    logger.info(f"  Топ монет:   {cfg['top_symbols']}")
    logger.info(f"  Мин. score:  {cfg['min_score_to_save']}")
    logger.info(f"  Интервал:    {cfg['scan_interval_minutes']} мин")
    logger.info("━" * 55 + "\n")

    if args.once:
        # Один прогон и выход
        signals = run_scan(cfg, db, logger, symbols)
        print_signals(signals)
        db.close()
    else:
        # Запускаем демона
        daemon = ScannerDaemon(cfg, db, logger, symbols)
        daemon.start()


if __name__ == "__main__":
    main()
