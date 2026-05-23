"""
╔══════════════════════════════════════════════════════╗
║         СКАНЕР СЕТАПОВ — ПРОБОЙ + ОБЪЁМ + RSI        ║
║  Рынки: US акции, крипта, Мосбиржа (MOEX API)        ║
╚══════════════════════════════════════════════════════╝

Использование:
    python scanner.py                      # US акции
    python scanner.py --market moex        # Мосбиржа
    python scanner.py --market crypto      # крипта
    python scanner.py --tickers AAPL TSLA  # свои тикеры
    python scanner.py --volume-mult 1.2 --rsi-max 75   # мягче
    python scanner.py --output results.csv              # сохранить
"""

import argparse
import warnings
import time
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import requests
import yfinance as yf

warnings.filterwarnings("ignore")

# ─────────────────────────────────────────────
#  СПИСКИ ТИКЕРОВ
# ─────────────────────────────────────────────

US_TICKERS = [
    "AAPL", "MSFT", "GOOGL", "AMZN", "NVDA", "META", "TSLA", "AMD",
    "NFLX", "CRM", "ORCL", "INTC", "QCOM", "MU", "AVGO", "TXN",
    "JPM", "GS", "MS", "BAC", "WFC", "V", "MA", "PYPL",
    "XOM", "CVX", "SLB", "KO", "PEP", "MCD", "SBUX", "NKE",
    "JNJ", "PFE", "MRNA", "ABBV", "LLY", "UNH",
    "SPY", "QQQ", "IWM", "XLF", "XLE", "XLK",
]

# Тикеры Мосбиржи — используем MOEX ISS API напрямую (без суффикса .ME)
MOEX_TICKERS = [
    "SBER", "GAZP", "LKOH", "YDEX", "NVTK", "ROSN", "TATN", "MGNT",
    "MTSS", "GMKN", "ALRS", "CHMF", "NLMK", "MAGN", "PLZL", "PHOR",
    "IRAO", "RUAL", "AFLT", "VTBR", "PIKK", "SNGS", "BSPB", "FLOT",
    "SMLT", "OZON", "TCSG", "POSI", "ASTR", "T",
]

CRYPTO_TICKERS = [
    "BTC-USD", "ETH-USD", "BNB-USD", "SOL-USD", "ADA-USD",
    "AVAX-USD", "DOT-USD", "LINK-USD", "XRP-USD", "DOGE-USD",
]

DEFAULTS = {
    "lookback_days":      252,
    "resistance_period":  20,
    "breakout_pct":       0.002,   # +0.2% выше уровня
    "volume_multiplier":  1.3,     # объём > среднего в 1.3x
    "volume_avg_period":  20,
    "rsi_period":         14,
    "rsi_overbought":     72,
    "min_price":          1.0,
    "min_avg_volume":     50_000,
}


# ─────────────────────────────────────────────
#  MOEX ISS API
# ─────────────────────────────────────────────

MOEX_BASE = "https://iss.moex.com/iss"

def moex_get_candles(ticker: str, days: int = 252) -> pd.DataFrame | None:
    """
    Загружает дневные свечи через MOEX ISS API.
    Бесплатно, без регистрации, работает с любым IP.
    """
    end_date   = datetime.today().strftime("%Y-%m-%d")
    start_date = (datetime.today() - timedelta(days=days)).strftime("%Y-%m-%d")

    url = (
        f"{MOEX_BASE}/engines/stock/markets/shares/boards/TQBR"
        f"/securities/{ticker}/candles.json"
        f"?from={start_date}&till={end_date}&interval=24&start=0"
    )

    try:
        r = requests.get(url, timeout=12, headers={"Accept": "application/json"})
        r.raise_for_status()
        data = r.json()

        candles = data.get("candles", {})
        columns = candles.get("columns", [])
        rows    = candles.get("data", [])

        if not rows:
            return None

        df = pd.DataFrame(rows, columns=columns)
        df = df.rename(columns={
            "open":   "Open",
            "high":   "High",
            "low":    "Low",
            "close":  "Close",
            "volume": "Volume",
            "begin":  "Date",
        })
        df["Date"] = pd.to_datetime(df["Date"])
        df = df.set_index("Date").sort_index()
        df = df[["Open", "High", "Low", "Close", "Volume"]].astype(float)
        return df

    except Exception:
        return None


# ─────────────────────────────────────────────
#  ИНДИКАТОРЫ
# ─────────────────────────────────────────────

def calc_rsi(series: pd.Series, period: int = 14) -> pd.Series:
    delta    = series.diff()
    gain     = delta.clip(lower=0)
    loss     = -delta.clip(upper=0)
    avg_gain = gain.ewm(com=period - 1, min_periods=period).mean()
    avg_loss = loss.ewm(com=period - 1, min_periods=period).mean()
    rs       = avg_gain / avg_loss.replace(0, np.nan)
    return 100 - (100 / (1 + rs))


def find_resistance(high: pd.Series, period: int) -> float:
    if len(high) < period + 1:
        return np.nan
    return float(high.iloc[-(period + 1):-1].max())


def calc_atr(high: pd.Series, low: pd.Series,
             close: pd.Series, period: int = 14) -> float:
    tr = pd.concat([
        high - low,
        (high - close.shift()).abs(),
        (low  - close.shift()).abs(),
    ], axis=1).max(axis=1)
    val = tr.rolling(period).mean().iloc[-1]
    return float(val) if not np.isnan(val) else 0.0


# ─────────────────────────────────────────────
#  АНАЛИЗ ОДНОГО ТИКЕРА
# ─────────────────────────────────────────────

def analyze_df(ticker: str, df: pd.DataFrame, params: dict) -> dict | None:
    if df is None or len(df) < params["resistance_period"] + 5:
        return None

    # Если MultiIndex (yfinance иногда возвращает)
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.get_level_values(0)

    close  = df["Close"].squeeze()
    high   = df["High"].squeeze()
    volume = df["Volume"].squeeze()

    last_close  = float(close.iloc[-1])
    last_volume = float(volume.iloc[-1])

    if last_close < params["min_price"]:
        return None

    avg_volume = float(volume.rolling(params["volume_avg_period"]).mean().iloc[-1])
    if np.isnan(avg_volume) or avg_volume < params["min_avg_volume"]:
        return None

    resistance = find_resistance(high, params["resistance_period"])
    if np.isnan(resistance) or resistance <= 0:
        return None

    # ── 1. Пробой уровня ──
    if last_close <= resistance * (1 + params["breakout_pct"]):
        return None

    # ── 2. Объём выше среднего ──
    volume_ratio = last_volume / avg_volume if avg_volume > 0 else 0
    if volume_ratio < params["volume_multiplier"]:
        return None

    # ── 3. RSI не перекуплен ──
    rsi_series = calc_rsi(close, params["rsi_period"])
    last_rsi   = float(rsi_series.iloc[-1])
    if np.isnan(last_rsi) or last_rsi >= params["rsi_overbought"]:
        return None

    # ── Дополнительные метрики ──
    atr       = calc_atr(high, df["Low"].squeeze(), close)
    pct_above = ((last_close - resistance) / resistance) * 100
    prev_cls  = float(close.iloc[-2]) if len(close) > 1 else last_close
    day_chg   = ((last_close - prev_cls) / prev_cls) * 100
    vol_5d    = float(volume.iloc[-5:].mean())
    vol_trend = "↑" if vol_5d > avg_volume else "↓"

    score  = 0.0
    score += min(2.0, volume_ratio / params["volume_multiplier"])
    score += 1.0 if last_rsi < 60 else 0.5
    score += 1.0 if pct_above < 1.0 else 0.5
    score += 0.5 if day_chg > 0 else 0.0
    stars  = "★" * round(score) + "☆" * (5 - round(score))

    return {
        "ticker":     ticker,
        "price":      round(last_close, 4),
        "resistance": round(resistance, 4),
        "above_%":    round(pct_above, 2),
        "rsi":        round(last_rsi, 1),
        "vol_ratio":  round(volume_ratio, 2),
        "vol_trend":  vol_trend,
        "day_chg_%":  round(day_chg, 2),
        "atr":        round(atr, 4),
        "signal":     stars,
        "score":      round(score, 2),
    }


def analyze_yfinance(ticker: str, params: dict) -> dict | None:
    try:
        end   = datetime.today()
        start = end - timedelta(days=params["lookback_days"])
        df    = yf.download(ticker, start=start, end=end,
                            progress=False, auto_adjust=True)
        return analyze_df(ticker, df, params)
    except Exception:
        return None


def analyze_moex(ticker: str, params: dict) -> dict | None:
    try:
        df = moex_get_candles(ticker, params["lookback_days"])
        return analyze_df(ticker, df, params)
    except Exception:
        return None


# ─────────────────────────────────────────────
#  СКАНЕР
# ─────────────────────────────────────────────

def scan(tickers: list[str], params: dict,
         market: str = "us", verbose: bool = True) -> pd.DataFrame:

    results = []
    total   = len(tickers)

    print(f"\n{'─'*55}")
    print(f"  СКАНИРОВАНИЕ {total} ТИКЕРОВ  [{market.upper()}]")
    print(f"{'─'*55}")
    print(f"  Уровень сопротивления : {params['resistance_period']} дней")
    print(f"  Пробой               : +{params['breakout_pct']*100:.1f}%")
    print(f"  Объём                : > {params['volume_multiplier']}x среднего")
    print(f"  RSI                  : < {params['rsi_overbought']}")
    print(f"{'─'*55}\n")

    for i, ticker in enumerate(tickers, 1):
        if verbose:
            print(f"  [{i:>3}/{total}] {ticker:<12}", end="", flush=True)

        if market == "moex":
            result = analyze_moex(ticker, params)
            time.sleep(0.15)   # не спамим MOEX ISS
        else:
            result = analyze_yfinance(ticker, params)

        if result:
            results.append(result)
            if verbose:
                print(f"✅  RSI={result['rsi']:.0f}  "
                      f"Vol={result['vol_ratio']:.1f}x  {result['signal']}")
        else:
            if verbose:
                print("·")

    df = pd.DataFrame(results)
    if not df.empty:
        df = df.sort_values("score", ascending=False).reset_index(drop=True)
    return df


def print_results(df: pd.DataFrame, params: dict):
    print(f"\n{'═'*55}")
    print(f"  НАЙДЕНО СЕТАПОВ: {len(df)}")
    print(f"{'═'*55}\n")

    if df.empty:
        print("  Подходящих сетапов не найдено.")
        print("  Попробуй смягчить параметры:")
        print("    python scanner.py --volume-mult 1.2 --rsi-max 75\n")
        return

    for _, row in df.iterrows():
        sign = "+" if row["day_chg_%"] >= 0 else ""
        sl   = round(row["resistance"] - row["atr"], 4)
        print(f"  {row['ticker']:<12} {row['signal']}")
        print(f"    Цена:        {row['price']}  ({sign}{row['day_chg_%']}% сегодня)")
        print(f"    Уровень:     {row['resistance']}  (+{row['above_%']}% выше)")
        print(f"    RSI:         {row['rsi']}")
        print(f"    Объём:       {row['vol_ratio']}x среднего  {row['vol_trend']}")
        print(f"    ATR:         {row['atr']}")
        print(f"    Стоп-идея:   {sl}  (уровень − ATR)")
        print()

    print(f"{'─'*55}")
    print(f"  Цель: RSI 65-70 или следующий уровень сопротивления")
    print(f"{'─'*55}\n")


# ─────────────────────────────────────────────
#  CLI
# ─────────────────────────────────────────────

def parse_args():
    p = argparse.ArgumentParser(
        description="Сканер сетапов: пробой уровня + объём + RSI",
        formatter_class=argparse.RawTextHelpFormatter,
    )
    p.add_argument("--tickers", nargs="+", metavar="T",
                   help="Свои тикеры через пробел")
    p.add_argument("--market", choices=["us", "moex", "crypto"], default="us",
                   help="Готовый список: us / moex / crypto (по умолч.: us)")
    p.add_argument("--resistance-period", type=int,
                   default=DEFAULTS["resistance_period"], metavar="N",
                   help=f"Период уровня сопротивления (дней, по умолч. {DEFAULTS['resistance_period']})")
    p.add_argument("--breakout-pct", type=float,
                   default=DEFAULTS["breakout_pct"], metavar="X",
                   help="Мин. %% выше уровня (напр. 0.003 = 0.3%%)")
    p.add_argument("--volume-mult", type=float,
                   default=DEFAULTS["volume_multiplier"], metavar="X",
                   help="Объём > среднего в X раз (напр. 1.2)")
    p.add_argument("--rsi-max", type=int,
                   default=DEFAULTS["rsi_overbought"], metavar="N",
                   help="Макс. RSI для входа (напр. 75)")
    p.add_argument("--output", metavar="FILE",
                   help="Сохранить результаты в CSV")
    p.add_argument("--quiet", action="store_true",
                   help="Без прогресса, только итог")
    return p.parse_args()


def main():
    args = parse_args()

    if args.tickers:
        tickers = [t.upper() for t in args.tickers]
        market  = args.market
    elif args.market == "moex":
        tickers = MOEX_TICKERS
        market  = "moex"
    elif args.market == "crypto":
        tickers = CRYPTO_TICKERS
        market  = "crypto"
    else:
        tickers = US_TICKERS
        market  = "us"

    params = DEFAULTS.copy()
    params["resistance_period"] = args.resistance_period
    params["breakout_pct"]      = args.breakout_pct
    params["volume_multiplier"] = args.volume_mult
    params["rsi_overbought"]    = args.rsi_max

    df = scan(tickers, params, market=market, verbose=not args.quiet)
    print_results(df, params)

    if args.output and not df.empty:
        df.to_csv(args.output, index=False)
        print(f"  Результаты сохранены: {args.output}\n")

    return df


if __name__ == "__main__":
    main()
