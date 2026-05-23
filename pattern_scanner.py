"""
╔══════════════════════════════════════════════════════════╗
║     СКАНЕР ПАТТЕРНОВ: ФЛАГ / ВЫМПЕЛ / КЛИН              ║
║                                                          ║
║  Ищет:                                                   ║
║    1. Импульсный рост/падение (сильный ход)              ║
║    2. Консолидацию с сужающимся диапазоном (треугольник) ║
║    3. Объём падает во время консолидации                 ║
║    4. Ожидаемый пробой в сторону импульса                ║
║                                                          ║
║  Источник: Binance API (бесплатно, без ключа)            ║
╚══════════════════════════════════════════════════════════╝

Использование:
    python pattern_scanner.py                         # скан всего рынка
    python pattern_scanner.py --symbols DASHUSDT BTCUSDT
    python pattern_scanner.py --direction bull         # только бычьи
    python pattern_scanner.py --direction bear         # только медвежьи
    python pattern_scanner.py --timeframe 15m          # таймфрейм
    python pattern_scanner.py --top 50                 # топ-50 по объёму
    python pattern_scanner.py --output patterns.csv
"""

import argparse
import time
import warnings
from datetime import datetime

import numpy as np
import pandas as pd
import requests

warnings.filterwarnings("ignore")

# ─────────────────────────────────────────────
#  BINANCE API (без ключей)
# ─────────────────────────────────────────────

BINANCE = "https://api.binance.com/api/v3"
BINANCE_FUTURES = "https://fapi.binance.com/fapi/v1"

def get_top_usdt_symbols(n: int = 100) -> list[str]:
    """Топ N USDT-пар по объёму торгов за 24ч (фьючерсы Binance)."""
    try:
        r = requests.get(f"{BINANCE_FUTURES}/ticker/24hr", timeout=10)
        r.raise_for_status()
        data = r.json()
        usdt = [x for x in data if x["symbol"].endswith("USDT")]
        usdt.sort(key=lambda x: float(x["quoteVolume"]), reverse=True)
        return [x["symbol"] for x in usdt[:n]]
    except Exception:
        # fallback — популярные пары
        return [
            "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT",
            "ADAUSDT", "DOGEUSDT", "AVAXUSDT", "LINKUSDT", "DOTUSDT",
            "MATICUSDT", "LTCUSDT", "ATOMUSDT", "NEARUSDT", "APTUSDT",
            "OPUSDT", "ARBUSDT", "INJUSDT", "SUIUSDT", "TIAUSDT",
            "SEIUSDT", "WLDUSDT", "FETUSDT", "AGIXUSDT", "RENDERUSDT",
            "JTOUSDT", "PYTHUSDT", "JUPUSDT", "ONDOUSDT", "EIGENUSDT",
        ]


def get_klines(symbol: str, interval: str = "5m",
               limit: int = 200, futures: bool = True) -> pd.DataFrame | None:
    """Загружает свечи с Binance (спот или фьючерсы)."""
    base = BINANCE_FUTURES if futures else BINANCE
    endpoint = f"{base}/klines"
    params = {"symbol": symbol, "interval": interval, "limit": limit}

    try:
        r = requests.get(endpoint, params=params, timeout=10)
        if r.status_code == 400:
            # пробуем спот
            r = requests.get(f"{BINANCE}/klines", params=params, timeout=10)
        r.raise_for_status()
        raw = r.json()

        if not raw or isinstance(raw, dict):
            return None

        df = pd.DataFrame(raw, columns=[
            "ts", "Open", "High", "Low", "Close", "Volume",
            "close_ts", "quote_vol", "trades", "taker_buy_base",
            "taker_buy_quote", "ignore"
        ])
        df["ts"] = pd.to_datetime(df["ts"], unit="ms")
        df = df.set_index("ts")
        for col in ["Open", "High", "Low", "Close", "Volume"]:
            df[col] = df[col].astype(float)
        return df

    except Exception:
        return None


# ─────────────────────────────────────────────
#  ОПРЕДЕЛЕНИЕ ПАТТЕРНОВ
# ─────────────────────────────────────────────

def find_impulse(close: pd.Series, high: pd.Series, low: pd.Series,
                 lookback: int = 30) -> dict | None:
    """
    Ищет импульсный ход перед текущей консолидацией.
    Пробует несколько окон консолидации (15, 20, 25 свечей),
    берёт лучший результат.
    """
    best = None
    for consol_window in [15, 20, 25, 30]:
        if len(close) < lookback + consol_window:
            continue
        pre = close.iloc[-(lookback + consol_window):-consol_window]
        if len(pre) < 5:
            continue
        pct = (pre.iloc[-1] - pre.iloc[0]) / pre.iloc[0] * 100
        if abs(pct) < 5:   # снижено с 8% до 5%
            continue
        if best is None or abs(pct) > abs(best["impulse_pct"]):
            direction = "bull" if pct > 0 else "bear"
            best = {
                "direction":    direction,
                "impulse_pct":  round(abs(pct), 1),
                "impulse_from": round(float(pre.iloc[0]), 6),
                "impulse_to":   round(float(pre.iloc[-1]), 6),
                "consol_window": consol_window,
            }
    return best


def analyze_consolidation(high: pd.Series, low: pd.Series,
                           volume: pd.Series,
                           window: int = 20) -> dict | None:
    """
    Анализирует последние window свечей на признаки консолидации:
    - диапазон High-Low сужается (треугольник/клин/вымпел)
    - объём убывает
    - амплитуда колебаний падает
    """
    if len(high) < window:
        return None

    h = high.iloc[-window:]
    l = low.iloc[-window:]
    v = volume.iloc[-window:]

    # Линейная регрессия по максимумам и минимумам
    x = np.arange(len(h))

    h_slope, h_intercept = np.polyfit(x, h.values, 1)
    l_slope, l_intercept = np.polyfit(x, l.values, 1)

    # Ширина диапазона в начале и конце окна
    range_start = float(h.iloc[0]  - l.iloc[0])
    range_end   = float(h.iloc[-1] - l.iloc[-1])

    if range_start <= 0:
        return None

    compression = (range_start - range_end) / range_start  # 0..1

    if compression < 0.15:   # диапазон должен сужаться хотя бы на 15%
        return None

    # Объём убывает во время консолидации (хороший признак)
    vol_first_half = float(v.iloc[:window//2].mean())
    vol_last_half  = float(v.iloc[window//2:].mean())
    vol_declining  = vol_last_half < vol_first_half

    # Наклон верхней и нижней линии
    # Восходящий клин: обе линии вверх, верхняя положе (медвежий паттерн)
    # Нисходящий клин: обе вниз, нижняя положе (бычий паттерн)
    # Симметричный треугольник: верхняя вниз, нижняя вверх

    mid_price = float((h + l).iloc[-1] / 2)
    slope_norm = mid_price if mid_price > 0 else 1

    h_slope_pct = (h_slope / slope_norm) * 100
    l_slope_pct = (l_slope / slope_norm) * 100

    # Определяем тип паттерна
    if h_slope_pct < -0.05 and l_slope_pct > 0.05:
        pattern = "Симметричный треугольник"
        pattern_en = "symm_triangle"
    elif h_slope_pct < -0.05 and l_slope_pct < -0.05:
        if abs(h_slope_pct) > abs(l_slope_pct):
            pattern = "Нисходящий треугольник"
            pattern_en = "desc_triangle"
        else:
            pattern = "Нисходящий клин (бычий)"
            pattern_en = "desc_wedge_bull"
    elif h_slope_pct > 0.05 and l_slope_pct > 0.05:
        if abs(l_slope_pct) > abs(h_slope_pct):
            pattern = "Восходящий треугольник"
            pattern_en = "asc_triangle"
        else:
            pattern = "Восходящий клин (медвежий)"
            pattern_en = "asc_wedge_bear"
    elif h_slope_pct < -0.05 and abs(l_slope_pct) < 0.05:
        pattern = "Нисходящий треугольник"
        pattern_en = "desc_triangle"
    elif l_slope_pct > 0.05 and abs(h_slope_pct) < 0.05:
        pattern = "Восходящий треугольник"
        pattern_en = "asc_triangle"
    else:
        pattern = "Флаг/Вымпел"
        pattern_en = "flag"

    # Текущее положение цены внутри паттерна
    h_now = h_intercept + h_slope * (len(h) - 1)
    l_now = l_intercept + l_slope * (len(l) - 1)
    range_now = h_now - l_now if h_now > l_now else range_end

    return {
        "pattern":       pattern,
        "pattern_en":    pattern_en,
        "compression":   round(compression * 100, 1),  # %
        "vol_declining": vol_declining,
        "h_slope_pct":   round(h_slope_pct, 4),
        "l_slope_pct":   round(l_slope_pct, 4),
        "resistance":    round(h_now, 6),
        "support":       round(l_now, 6),
        "range_now":     round(range_now, 6),
    }


def expected_breakout(impulse: dict, consol: dict) -> str:
    """Определяет ожидаемое направление пробоя."""
    imp_dir = impulse["direction"]
    pat     = consol["pattern_en"]

    # Медвежьи паттерны после роста
    if pat == "asc_wedge_bear":
        return "bear"
    # Бычьи паттерны после падения
    if pat == "desc_wedge_bull":
        return "bull"
    # Нейтральные паттерны — в сторону импульса
    if imp_dir == "bull":
        return "bull"
    return "bear"


def score_setup(impulse: dict, consol: dict,
                breakout_dir: str, last_rsi: float) -> float:
    """Оценка силы сетапа от 0 до 5."""
    score = 0.0
    score += min(1.5, impulse["impulse_pct"] / 20)  # сила импульса
    score += min(1.0, consol["compression"] / 50)    # степень сжатия
    score += 0.5 if consol["vol_declining"] else 0   # объём убывает
    # RSI в нейтральной зоне (не перекуплен/перепродан)
    if 35 < last_rsi < 65:
        score += 1.0
    elif 30 < last_rsi < 70:
        score += 0.5
    score += 1.0 if consol["pattern_en"] in (
        "flag", "symm_triangle", "desc_wedge_bull"
    ) else 0.5
    return round(min(5.0, score), 2)


def calc_rsi(series: pd.Series, period: int = 14) -> float:
    delta    = series.diff()
    gain     = delta.clip(lower=0)
    loss     = -delta.clip(upper=0)
    avg_gain = gain.ewm(com=period - 1, min_periods=period).mean()
    avg_loss = loss.ewm(com=period - 1, min_periods=period).mean()
    rs       = avg_gain / avg_loss.replace(0, np.nan)
    rsi      = 100 - (100 / (1 + rs))
    val      = rsi.iloc[-1]
    return round(float(val), 1) if not np.isnan(val) else 50.0


# ─────────────────────────────────────────────
#  АНАЛИЗ ОДНОГО СИМВОЛА
# ─────────────────────────────────────────────

def analyze_symbol(symbol: str, interval: str,
                   consol_window: int = 20,
                   impulse_lookback: int = 30,
                   direction_filter: str = "both") -> dict | None:
    df = get_klines(symbol, interval=interval, limit=200)
    if df is None or len(df) < 60:
        return None

    close  = df["Close"]
    high   = df["High"]
    low    = df["Low"]
    volume = df["Volume"]

    # 1. Импульс (автоматически подбирает лучшее окно консолидации)
    impulse = find_impulse(close, high, low, lookback=impulse_lookback)
    if impulse is None:
        return None

    # Используем окно консолидации найденное в find_impulse
    consol_window = impulse.get("consol_window", consol_window)

    # 2. Консолидация
    consol = analyze_consolidation(high, low, volume, window=consol_window)
    if consol is None:
        return None

    # 3. Направление пробоя
    breakout_dir = expected_breakout(impulse, consol)

    # Фильтр по направлению
    if direction_filter == "bull" and breakout_dir != "bull":
        return None
    if direction_filter == "bear" and breakout_dir != "bear":
        return None

    # 4. RSI
    rsi = calc_rsi(close)

    # 5. Оценка
    score = score_setup(impulse, consol, breakout_dir, rsi)

    last_price = round(float(close.iloc[-1]), 6)

    # Насколько цена близко к пробою (0% = у края, 100% = в центре)
    range_now   = consol["range_now"] if consol["range_now"] > 0 else 1e-9
    if breakout_dir == "bull":
        dist_to_break = abs(consol["resistance"] - last_price) / range_now * 100
    else:
        dist_to_break = abs(last_price - consol["support"]) / range_now * 100

    # Цели пробоя (примерные)
    imp_range = abs(impulse["impulse_to"] - impulse["impulse_from"])
    if breakout_dir == "bull":
        target = round(consol["resistance"] + imp_range * 0.5, 6)
        stop   = round(consol["support"] - consol["range_now"] * 0.3, 6)
    else:
        target = round(consol["support"] - imp_range * 0.5, 6)
        stop   = round(consol["resistance"] + consol["range_now"] * 0.3, 6)

    return {
        "symbol":        symbol,
        "price":         last_price,
        "pattern":       consol["pattern"],
        "direction":     "↑ LONG" if breakout_dir == "bull" else "↓ SHORT",
        "impulse_%":     impulse["impulse_pct"],
        "impulse_dir":   impulse["direction"],
        "compression%":  consol["compression"],
        "vol_drop":      "✓" if consol["vol_declining"] else "✗",
        "rsi":           rsi,
        "resistance":    consol["resistance"],
        "support":       consol["support"],
        "near_break%":   round(dist_to_break, 1),  # чем меньше — тем ближе к пробою
        "target":        target,
        "stop":          stop,
        "score":         score,
        "stars":         "★" * round(score) + "☆" * (5 - round(score)),
    }


# ─────────────────────────────────────────────
#  СКАНЕР
# ─────────────────────────────────────────────

def scan(symbols: list[str], interval: str = "5m",
         consol_window: int = 20, impulse_lookback: int = 30,
         direction: str = "both",
         verbose: bool = True) -> pd.DataFrame:

    results = []
    total   = len(symbols)

    print(f"\n{'─'*60}")
    print(f"  СКАНЕР ПАТТЕРНОВ КРИПТЫ  [{interval}]")
    print(f"{'─'*60}")
    print(f"  Тикеров для скана: {total}")
    print(f"  Консолидация:      последние {consol_window} свечей")
    print(f"  Импульс:           {impulse_lookback} свечей до консолидации")
    print(f"  Направление:       {direction}")
    print(f"{'─'*60}\n")

    for i, sym in enumerate(symbols, 1):
        if verbose:
            print(f"  [{i:>3}/{total}] {sym:<16}", end="", flush=True)

        result = analyze_symbol(
            sym, interval,
            consol_window=consol_window,
            impulse_lookback=impulse_lookback,
            direction_filter=direction,
        )
        time.sleep(0.05)  # небольшая пауза

        if result:
            results.append(result)
            if verbose:
                dir_icon = "🟢" if "LONG" in result["direction"] else "🔴"
                print(f"{dir_icon} {result['pattern']:<28} "
                      f"RSI={result['rsi']:.0f}  {result['stars']}")
        else:
            if verbose:
                print("·")

    df = pd.DataFrame(results)
    if not df.empty:
        df = df.sort_values("score", ascending=False).reset_index(drop=True)
    return df


def print_results(df: pd.DataFrame):
    print(f"\n{'═'*60}")
    print(f"  НАЙДЕНО ПАТТЕРНОВ: {len(df)}")
    print(f"{'═'*60}\n")

    if df.empty:
        print("  Паттернов не найдено. Попробуй:")
        print("    --timeframe 15m  (более крупный ТФ)")
        print("    --impulse 20     (меньший импульс)\n")
        return

    for _, r in df.iterrows():
        dir_icon = "🟢" if "LONG" in r["direction"] else "🔴"
        near = r.get("near_break%", 100)
        fire = " 🔥 БЛИЗКО К ПРОБОЮ" if isinstance(near, float) and near < 20 else ""
        print(f"  {dir_icon} {r['symbol']:<16} {r['direction']}  {r['stars']}{fire}")
        print(f"     Паттерн:      {r['pattern']}")
        print(f"     Цена:         {r['price']}")
        print(f"     Импульс:      {r['impulse_dir'].upper()} {r['impulse_%']}%")
        print(f"     Сжатие:       {r['compression%']}%  |  Объём падает: {r['vol_drop']}")
        print(f"     RSI:          {r['rsi']}")
        print(f"     Сопротивл.:   {r['resistance']}  |  Поддержка: {r['support']}")
        print(f"     До пробоя:    ~{near}% от диапазона (меньше = ближе к входу)")
        print(f"     Цель:         {r['target']}  |  Стоп: {r['stop']}")
        print()

    print(f"{'─'*60}")
    print("  Вход — на пробое уровня с закрытием свечи ЗА уровнем.")
    print("  Дополнительно проверяй объём на свече пробоя (должен расти).")
    print(f"{'─'*60}\n")


# ─────────────────────────────────────────────
#  CLI
# ─────────────────────────────────────────────

def parse_args():
    p = argparse.ArgumentParser(
        description="Сканер паттернов крипты: флаг/вымпел/клин",
        formatter_class=argparse.RawTextHelpFormatter,
    )
    p.add_argument("--symbols", nargs="+", metavar="SYM",
                   help="Конкретные символы (напр. BTCUSDT SOLUSDT)")
    p.add_argument("--top", type=int, default=80, metavar="N",
                   help="Топ N символов по объёму (по умолч. 80)")
    p.add_argument("--timeframe", default="5m",
                   choices=["1m","3m","5m","15m","30m","1h","4h"],
                   help="Таймфрейм (по умолч. 5m)")
    p.add_argument("--direction", default="both",
                   choices=["bull","bear","both"],
                   help="Направление пробоя: bull / bear / both")
    p.add_argument("--consol", type=int, default=20, metavar="N",
                   help="Свечей консолидации (по умолч. 20)")
    p.add_argument("--impulse", type=int, default=30, metavar="N",
                   help="Свечей для оценки импульса (по умолч. 30)")
    p.add_argument("--output", metavar="FILE",
                   help="Сохранить в CSV")
    p.add_argument("--quiet", action="store_true",
                   help="Без прогресса")
    return p.parse_args()


def main():
    args = parse_args()

    if args.symbols:
        symbols = [s.upper() for s in args.symbols]
    else:
        print(f"\n  Загружаю топ {args.top} символов по объёму...", flush=True)
        symbols = get_top_usdt_symbols(args.top)
        print(f"  Получено: {len(symbols)} символов\n")

    df = scan(
        symbols,
        interval=args.timeframe,
        consol_window=args.consol,
        impulse_lookback=args.impulse,
        direction=args.direction,
        verbose=not args.quiet,
    )
    print_results(df)

    if args.output and not df.empty:
        df.to_csv(args.output, index=False)
        print(f"  Сохранено: {args.output}\n")

    return df


if __name__ == "__main__":
    main()
