"""
╔══════════════════════════════════════════════════════════╗
║   AI_FILTER.PY — интеллектуальный фильтр сигналов        ║
║                                                          ║
║  Что делает:                                             ║
║    • Берёт сигналы со статусом 'new' из БД               ║
║    • Прогоняет каждый через 7 независимых проверок        ║
║    • Выставляет итоговый score 0-10                       ║
║    • Помечает статус: filtered (хороший) / rejected       ║
║    • Объясняет причину каждого решения                    ║
║                                                          ║
║  7 проверок:                                             ║
║    1. RSI-конфликт с направлением                        ║
║    2. Объём на пробойной свече                           ║
║    3. Рыночный контекст (BTC тренд)                      ║
║    4. Временной фильтр (время суток / сессия)            ║
║    5. Качество паттерна (тип + сила импульса)            ║
║    6. Недавняя волатильность (не входим в spike)          ║
║    7. Уровень ликвидности (объём пары)                   ║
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

sys.path.insert(0, str(Path(__file__).parent))
from database import DB

# ─────────────────────────────────────────────
#  НАСТРОЙКИ ФИЛЬТРА
# ─────────────────────────────────────────────

FILTER_CFG = {
    # Минимальный итоговый score для прохождения фильтра (0-10)
    "min_score_to_pass":   4.5,

    # RSI-проверка
    "rsi_conflict_bull":   65,   # bull-сигнал с RSI > X — конфликт
    "rsi_conflict_bear":   35,   # bear-сигнал с RSI < X — конфликт
    "rsi_ideal_bull_max":  58,   # идеальный RSI для bull (не перекуплен)
    "rsi_ideal_bear_min":  42,   # идеальный RSI для bear (не перепродан)

    # Объём на последней свече
    "volume_good":         1.5,  # объём > 1.5x среднего — хорошо
    "volume_great":        2.5,  # объём > 2.5x — отлично

    # BTC контекст
    "btc_trend_period":    20,   # свечей для определения тренда BTC
    "btc_strong_trend":    3.0,  # % изменение BTC за период = сильный тренд

    # Волатильность
    "spike_threshold":     4.0,  # если последняя свеча > 4x ATR — spike, не входим
    "atr_period":          14,

    # Ликвидность (средний объём)
    "min_avg_volume_usdt": 1_000_000,  # мин. $1M среднего объёма

    # Время (UTC часы) — лучшие торговые сессии
    "good_hours_utc": list(range(6, 22)),   # 6:00-22:00 UTC

    # Веса каждой проверки в итоговом score
    "weights": {
        "rsi":          2.0,   # RSI-конфликт — критично
        "volume":       1.5,   # объём — важно
        "btc_context":  1.5,   # тренд BTC — важно
        "pattern":      2.0,   # качество паттерна — критично
        "volatility":   1.0,   # волатильность
        "liquidity":    1.0,   # ликвидность
        "session":      1.0,   # время суток
    },
}

BINANCE_FUTURES = "https://fapi.binance.com/fapi/v1"


# ─────────────────────────────────────────────
#  ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ
# ─────────────────────────────────────────────

def get_klines(symbol: str, interval: str = "5m",
               limit: int = 50) -> pd.DataFrame | None:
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


def calc_atr(df: pd.DataFrame, period: int = 14) -> float:
    high, low, close = df["High"], df["Low"], df["Close"]
    tr = pd.concat([
        high - low,
        (high - close.shift()).abs(),
        (low  - close.shift()).abs(),
    ], axis=1).max(axis=1)
    val = tr.rolling(period).mean().iloc[-1]
    return float(val) if not np.isnan(val) else 0.0


def calc_rsi(series: pd.Series, period: int = 14) -> float:
    delta = series.diff()
    gain  = delta.clip(lower=0).ewm(com=period-1, min_periods=period).mean()
    loss  = (-delta.clip(upper=0)).ewm(com=period-1, min_periods=period).mean()
    rs    = gain / loss.replace(0, np.nan)
    val   = (100 - 100 / (1 + rs)).iloc[-1]
    return round(float(val), 1) if not np.isnan(val) else 50.0


def ema(series: pd.Series, period: int) -> pd.Series:
    return series.ewm(span=period, adjust=False).mean()


# ─────────────────────────────────────────────
#  7 НЕЗАВИСИМЫХ ПРОВЕРОК
#  Каждая возвращает (score: 0.0-1.0, reason: str)
# ─────────────────────────────────────────────

class CheckResult:
    """Результат одной проверки."""
    def __init__(self, score: float, label: str, detail: str, passed: bool):
        self.score  = round(max(0.0, min(1.0, score)), 3)
        self.label  = label
        self.detail = detail
        self.passed = passed   # True = прошёл, False = красный флаг

    def __repr__(self):
        icon = "✅" if self.passed else "⚠️ "
        return f"{icon} [{self.label}] {self.detail} (score={self.score})"


def check_rsi(signal: dict, df: pd.DataFrame, cfg: dict) -> CheckResult:
    """
    Проверка 1: RSI-конфликт.
    Плохо: bull-сигнал при RSI>65 (перекуплен), bear при RSI<35 (перепродан).
    Хорошо: RSI в нейтральной зоне, согласован с направлением.
    """
    rsi       = signal.get("rsi") or calc_rsi(df["Close"])
    direction = signal["direction"]

    if direction == "bull":
        if rsi > cfg["rsi_conflict_bull"]:
            return CheckResult(0.1, "RSI",
                f"RSI={rsi} — перекуплен для LONG (>{cfg['rsi_conflict_bull']})",
                passed=False)
        elif rsi <= cfg["rsi_ideal_bull_max"]:
            return CheckResult(1.0, "RSI",
                f"RSI={rsi} — идеально для LONG (≤{cfg['rsi_ideal_bull_max']})",
                passed=True)
        else:
            score = 1.0 - (rsi - cfg["rsi_ideal_bull_max"]) / (
                cfg["rsi_conflict_bull"] - cfg["rsi_ideal_bull_max"])
            return CheckResult(score, "RSI",
                f"RSI={rsi} — нейтрально для LONG",
                passed=True)
    else:  # bear
        if rsi < cfg["rsi_conflict_bear"]:
            return CheckResult(0.1, "RSI",
                f"RSI={rsi} — перепродан для SHORT (<{cfg['rsi_conflict_bear']})",
                passed=False)
        elif rsi >= cfg["rsi_ideal_bear_min"]:
            return CheckResult(1.0, "RSI",
                f"RSI={rsi} — идеально для SHORT (≥{cfg['rsi_ideal_bear_min']})",
                passed=True)
        else:
            score = (rsi - cfg["rsi_conflict_bear"]) / (
                cfg["rsi_ideal_bear_min"] - cfg["rsi_conflict_bear"])
            return CheckResult(score, "RSI",
                f"RSI={rsi} — нейтрально для SHORT",
                passed=True)


def check_volume(signal: dict, df: pd.DataFrame, cfg: dict) -> CheckResult:
    """
    Проверка 2: Объём на последних свечах.
    Сравниваем объём последней свечи (и предыдущей) со средним.
    Хотим видеть рост объёма на подходе к уровню.
    """
    vol     = df["Volume"]
    avg_vol = float(vol.rolling(20).mean().iloc[-1])
    if avg_vol <= 0:
        return CheckResult(0.5, "Объём", "Нет данных по объёму", passed=True)

    last_vol  = float(vol.iloc[-1])
    prev_vol  = float(vol.iloc[-2])
    ratio     = last_vol / avg_vol
    vol_trend = "↑" if last_vol > prev_vol else "↓"

    stored_ratio = signal.get("volume_ratio", ratio)

    if ratio >= cfg["volume_great"]:
        return CheckResult(1.0, "Объём",
            f"Объём {ratio:.1f}x среднего {vol_trend} — отлично",
            passed=True)
    elif ratio >= cfg["volume_good"]:
        score = 0.7 + 0.3 * (ratio - cfg["volume_good"]) / (
            cfg["volume_great"] - cfg["volume_good"])
        return CheckResult(score, "Объём",
            f"Объём {ratio:.1f}x среднего {vol_trend} — хорошо",
            passed=True)
    elif ratio >= 0.8:
        return CheckResult(0.4, "Объём",
            f"Объём {ratio:.1f}x среднего {vol_trend} — слабовато",
            passed=True)
    else:
        return CheckResult(0.1, "Объём",
            f"Объём {ratio:.1f}x среднего — очень низкий",
            passed=False)


def check_btc_context(signal: dict, df: pd.DataFrame, cfg: dict) -> CheckResult:
    """
    Проверка 3: Рыночный контекст через BTC.
    Если монета — LONG, хотим чтобы BTC не падал сильно.
    Если SHORT — хотим чтобы BTC не рос.
    Если сам символ = BTCUSDT — смотрим на более крупный ТФ.
    """
    symbol    = signal["symbol"]
    direction = signal["direction"]
    tf        = signal.get("timeframe", "15m")

    # Для BTC смотрим на 1h
    btc_tf = "1h" if symbol == "BTCUSDT" else tf
    btc_df = get_klines("BTCUSDT", btc_tf, limit=30)
    if btc_df is None:
        return CheckResult(0.5, "BTC", "Нет данных BTC — пропускаю", passed=True)

    close     = btc_df["Close"]
    period    = min(cfg["btc_trend_period"], len(close) - 1)
    btc_chg   = (float(close.iloc[-1]) - float(close.iloc[-period])) / float(
        close.iloc[-period]) * 100

    # EMA тренд
    ema_fast = float(ema(close, 8).iloc[-1])
    ema_slow = float(ema(close, 21).iloc[-1])
    btc_trending_up   = ema_fast > ema_slow and btc_chg > 0
    btc_trending_down = ema_fast < ema_slow and btc_chg < 0

    strong = cfg["btc_strong_trend"]

    if direction == "bull":
        if btc_trending_up and btc_chg > strong:
            return CheckResult(1.0, "BTC",
                f"BTC растёт {btc_chg:+.1f}% — поддерживает LONG",
                passed=True)
        elif btc_trending_down and btc_chg < -strong:
            return CheckResult(0.1, "BTC",
                f"BTC падает {btc_chg:+.1f}% — противоречит LONG",
                passed=False)
        else:
            score = 0.5 + min(0.4, btc_chg / (strong * 2))
            return CheckResult(score, "BTC",
                f"BTC нейтрален {btc_chg:+.1f}%",
                passed=True)
    else:  # bear
        if btc_trending_down and btc_chg < -strong:
            return CheckResult(1.0, "BTC",
                f"BTC падает {btc_chg:+.1f}% — поддерживает SHORT",
                passed=True)
        elif btc_trending_up and btc_chg > strong:
            return CheckResult(0.1, "BTC",
                f"BTC растёт {btc_chg:+.1f}% — противоречит SHORT",
                passed=False)
        else:
            score = 0.5 + min(0.4, abs(btc_chg) / (strong * 2))
            return CheckResult(score, "BTC",
                f"BTC нейтрален {btc_chg:+.1f}%",
                passed=True)


def check_session(signal: dict, df: pd.DataFrame, cfg: dict) -> CheckResult:
    """
    Проверка 4: Торговая сессия.
    Лучшее время: Европа + США (8:00-21:00 UTC).
    Худшее: ночь UTC (низкая ликвидность, ложные пробои).
    """
    now_h = datetime.now(timezone.utc).hour

    if now_h in range(13, 21):   # 13-21 UTC = пик США
        return CheckResult(1.0, "Сессия",
            f"{now_h}:xx UTC — пик американской сессии",
            passed=True)
    elif now_h in range(7, 13):  # 7-13 UTC = Европа
        return CheckResult(0.8, "Сессия",
            f"{now_h}:xx UTC — европейская сессия",
            passed=True)
    elif now_h in range(1, 7):   # 1-7 UTC = Азия
        return CheckResult(0.5, "Сессия",
            f"{now_h}:xx UTC — азиатская сессия",
            passed=True)
    else:                         # 21-01 UTC = ночь
        return CheckResult(0.2, "Сессия",
            f"{now_h}:xx UTC — низкая ликвидность (ночь UTC)",
            passed=False)


def check_pattern_quality(signal: dict, df: pd.DataFrame,
                           cfg: dict) -> CheckResult:
    """
    Проверка 5: Качество паттерна.
    Оцениваем: тип паттерна, силу импульса, степень сжатия,
    падение объёма во время консолидации.
    """
    pattern     = signal.get("pattern", "")
    impulse_pct = signal.get("impulse_pct", 0) or 0
    compression = signal.get("compression_pct", 0) or 0
    vol_decl    = signal.get("vol_declining", False)

    # Рейтинг паттернов по надёжности
    pattern_scores = {
        "Флаг/Вымпел":                  1.0,
        "Симметричный треугольник":      0.85,
        "Нисходящий клин (бычий)":       0.90,
        "Восходящий клин (медвежий)":    0.90,
        "Восходящий треугольник":        0.80,
        "Нисходящий треугольник":        0.80,
    }
    pat_score = pattern_scores.get(pattern, 0.6)

    # Импульс: 5% = слабо, 15% = хорошо, 30%+ = отлично
    if impulse_pct >= 30:
        imp_score = 1.0
    elif impulse_pct >= 15:
        imp_score = 0.7 + 0.3 * (impulse_pct - 15) / 15
    elif impulse_pct >= 5:
        imp_score = 0.4 + 0.3 * (impulse_pct - 5) / 10
    else:
        imp_score = 0.2

    # Сжатие: 15% = минимум, 50%+ = хорошо
    comp_score = min(1.0, compression / 50)

    # Объём падал = хорошо
    vol_score = 1.0 if vol_decl else 0.5

    total = (pat_score * 0.35 + imp_score * 0.30 +
             comp_score * 0.20 + vol_score * 0.15)

    reasons = [
        f"паттерн={pattern} ({pat_score:.0%})",
        f"импульс={impulse_pct}% ({imp_score:.0%})",
        f"сжатие={compression}%",
        f"объём{'↓' if vol_decl else '→'}",
    ]

    return CheckResult(total, "Паттерн",
        "  ".join(reasons),
        passed=total >= 0.5)


def check_volatility(signal: dict, df: pd.DataFrame, cfg: dict) -> CheckResult:
    """
    Проверка 6: Волатильность / спайк.
    Не входим если последняя свеча аномально большая (spike).
    Хотим: последние свечи в пределах 1-2 ATR.
    """
    atr = calc_atr(df, cfg["atr_period"])
    if atr <= 0:
        return CheckResult(0.5, "Волатильность",
            "Нет данных ATR", passed=True)

    last_candle_size = abs(float(df["High"].iloc[-1]) -
                           float(df["Low"].iloc[-1]))
    ratio = last_candle_size / atr

    if ratio > cfg["spike_threshold"]:
        return CheckResult(0.0, "Волатильность",
            f"Свеча = {ratio:.1f}x ATR — SPIKE, пропускаю",
            passed=False)
    elif ratio > 2.5:
        return CheckResult(0.4, "Волатильность",
            f"Свеча = {ratio:.1f}x ATR — повышенная волатильность",
            passed=True)
    elif ratio < 0.5:
        return CheckResult(0.6, "Волатильность",
            f"Свеча = {ratio:.1f}x ATR — очень сжатая",
            passed=True)
    else:
        return CheckResult(1.0, "Волатильность",
            f"Свеча = {ratio:.1f}x ATR — норма",
            passed=True)


def check_liquidity(signal: dict, df: pd.DataFrame, cfg: dict) -> CheckResult:
    """
    Проверка 7: Ликвидность монеты.
    Средний объём в USDT должен быть достаточным.
    Малоликвидные монеты = широкий спред, слипейдж, манипуляции.
    """
    close     = df["Close"]
    volume    = df["Volume"]
    # Объём в USDT = объём монет × цена
    usdt_vol  = volume * close
    avg_usdt  = float(usdt_vol.rolling(20).mean().iloc[-1])
    threshold = cfg["min_avg_volume_usdt"]

    if avg_usdt >= threshold * 5:
        return CheckResult(1.0, "Ликвидность",
            f"Avg объём ${avg_usdt/1e6:.1f}M — отлично",
            passed=True)
    elif avg_usdt >= threshold:
        score = 0.6 + 0.4 * (avg_usdt - threshold) / (threshold * 4)
        return CheckResult(score, "Ликвидность",
            f"Avg объём ${avg_usdt/1e6:.2f}M — достаточно",
            passed=True)
    elif avg_usdt >= threshold * 0.3:
        return CheckResult(0.3, "Ликвидность",
            f"Avg объём ${avg_usdt/1e3:.0f}K — низкий",
            passed=False)
    else:
        return CheckResult(0.0, "Ликвидность",
            f"Avg объём ${avg_usdt/1e3:.0f}K — слишком низкий",
            passed=False)


# ─────────────────────────────────────────────
#  ИТОГОВЫЙ ФИЛЬТР
# ─────────────────────────────────────────────

class FilterResult:
    """Полный результат фильтрации одного сигнала."""

    def __init__(self, signal: dict, checks: dict[str, CheckResult],
                 final_score: float, passed: bool, cfg: dict):
        self.signal      = signal
        self.checks      = checks
        self.final_score = round(final_score, 2)
        self.passed      = passed
        self.cfg         = cfg

        # Собираем причины отклонения
        self.red_flags = [
            c for c in checks.values() if not c.passed
        ]
        self.reject_reason = (
            " | ".join(c.detail for c in self.red_flags)
            if self.red_flags else None
        )

    def summary(self) -> str:
        """Однострочная сводка для лога."""
        icon   = "✅ PASS" if self.passed else "❌ SKIP"
        symbol = self.signal["symbol"]
        tf     = self.signal.get("timeframe", "?")
        pat    = self.signal.get("pattern", "")
        return (f"{icon}  {symbol:<14} {tf:<5}  score={self.final_score}/10  "
                f"{pat}")

    def full_report(self) -> str:
        """Полный отчёт по всем проверкам."""
        lines = [
            f"\n{'─'*55}",
            f"  {self.signal['symbol']} {self.signal.get('timeframe','?')}  "
            f"{'↑ LONG' if self.signal['direction']=='bull' else '↓ SHORT'}",
            f"  Паттерн: {self.signal.get('pattern','')}",
            f"  Итоговый score: {self.final_score}/10  "
            f"{'✅ ПРОШЁЛ' if self.passed else '❌ ОТКЛОНЁН'}",
            f"{'─'*55}",
        ]
        weights = self.cfg["weights"]
        for key, check in self.checks.items():
            w      = weights.get(key, 1.0)
            ws     = round(check.score * w, 2)
            icon   = "✅" if check.passed else "⚠️ "
            lines.append(
                f"  {icon} {check.label:<16} "
                f"{check.score:.2f} × {w:.1f} = {ws:.2f}   {check.detail}"
            )
        if self.red_flags:
            lines.append(f"{'─'*55}")
            lines.append(f"  🚩 Красные флаги: {len(self.red_flags)}")
            for rf in self.red_flags:
                lines.append(f"     • {rf.detail}")
        lines.append(f"{'─'*55}")
        return "\n".join(lines)


def filter_signal(signal: dict, cfg: dict = FILTER_CFG) -> FilterResult:
    """
    Главная функция фильтрации одного сигнала.
    Загружает свежие данные и прогоняет через 7 проверок.
    """
    symbol = signal["symbol"]
    tf     = signal.get("timeframe", "5m")

    # Загружаем свежие свечи
    df = get_klines(symbol, tf, limit=60)
    if df is None or len(df) < 20:
        # Нет данных — нейтральный результат
        return FilterResult(
            signal=signal,
            checks={},
            final_score=0.0,
            passed=False,
            cfg=cfg,
        )

    # Запускаем все 7 проверок
    checks: dict[str, CheckResult] = {
        "rsi":         check_rsi(signal, df, cfg),
        "volume":      check_volume(signal, df, cfg),
        "btc_context": check_btc_context(signal, df, cfg),
        "session":     check_session(signal, df, cfg),
        "pattern":     check_pattern_quality(signal, df, cfg),
        "volatility":  check_volatility(signal, df, cfg),
        "liquidity":   check_liquidity(signal, df, cfg),
    }

    # Взвешенная сумма → нормируем к шкале 0-10
    weights    = cfg["weights"]
    total_w    = sum(weights.values())
    raw_score  = sum(
        checks[k].score * weights.get(k, 1.0)
        for k in checks
    )
    final_score = (raw_score / total_w) * 10

    # Жёсткие красные флаги — автоматическое отклонение
    # независимо от общего score
    hard_fails = [k for k, c in checks.items()
                  if not c.passed and c.score == 0.0]

    passed = (final_score >= cfg["min_score_to_pass"]
              and len(hard_fails) == 0)

    return FilterResult(
        signal=signal,
        checks=checks,
        final_score=final_score,
        passed=passed,
        cfg=cfg,
    )


# ─────────────────────────────────────────────
#  ПАКЕТНАЯ ФИЛЬТРАЦИЯ (для планировщика)
# ─────────────────────────────────────────────

def run_filter(db: DB, logger: logging.Logger,
               cfg: dict = FILTER_CFG,
               verbose: bool = False) -> dict:
    """
    Берёт все 'new' сигналы из БД, фильтрует, обновляет статус.
    Возвращает статистику прогона.
    """
    pending = db.get_pending_signals()
    if not pending:
        logger.info("AI-фильтр: нет новых сигналов для обработки")
        return {"processed": 0, "passed": 0, "rejected": 0}

    logger.info(f"AI-фильтр: начинаю обработку {len(pending)} сигналов")
    logger.info(f"Мин. score для прохождения: {cfg['min_score_to_pass']}/10")

    passed_list   = []
    rejected_list = []

    for signal in pending:
        try:
            result = filter_signal(dict(signal), cfg)
            time.sleep(0.1)  # не флудим API

            if verbose:
                print(result.full_report())
            else:
                logger.info(f"  {result.summary()}")

            new_status = "filtered" if result.passed else "rejected"
            db.update_signal_status(
                signal_id = signal["id"],
                status    = new_status,
                ai_score  = result.final_score,
            )

            if result.passed:
                passed_list.append({**dict(signal),
                                    "ai_score": result.final_score,
                                    "filter_result": result})
            else:
                rejected_list.append(signal)

        except Exception as e:
            logger.warning(f"  Ошибка фильтрации {signal.get('symbol')}: {e}")

    total = len(pending)
    n_pass = len(passed_list)
    n_rej  = len(rejected_list)
    logger.info(
        f"AI-фильтр завершён: {total} сигналов  →  "
        f"✅ {n_pass} прошли  ❌ {n_rej} отклонены  "
        f"({n_pass/total*100:.0f}% pass rate)"
    )

    return {
        "processed": total,
        "passed":    n_pass,
        "rejected":  n_rej,
        "signals":   passed_list,
    }


# ─────────────────────────────────────────────
#  РУЧНОЙ РЕЖИМ / ОТЛАДКА
# ─────────────────────────────────────────────

def filter_one(symbol: str, direction: str, pattern: str,
               timeframe: str = "5m", rsi: float = 50.0,
               impulse_pct: float = 10.0, compression_pct: float = 40.0,
               volume_ratio: float = 1.5, vol_declining: bool = True,
               cfg: dict = FILTER_CFG) -> FilterResult:
    """
    Удобная функция для ручной проверки одного сигнала.
    Можно вызывать из скрипта или REPL.

    Пример:
        result = filter_one("BTCUSDT", "bull", "Флаг/Вымпел", rsi=52)
        print(result.full_report())
    """
    signal = {
        "symbol":          symbol,
        "timeframe":       timeframe,
        "direction":       direction,
        "pattern":         pattern,
        "rsi":             rsi,
        "impulse_pct":     impulse_pct,
        "compression_pct": compression_pct,
        "volume_ratio":    volume_ratio,
        "vol_declining":   vol_declining,
    }
    return filter_signal(signal, cfg)


# ─────────────────────────────────────────────
#  ДЕМО
# ─────────────────────────────────────────────

if __name__ == "__main__":
    import tempfile, os

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%H:%M:%S",
    )
    logger = logging.getLogger("ai_filter_demo")

    print("\n" + "═"*55)
    print("  ДЕМО AI-ФИЛЬТРА")
    print("  (работает на реальных данных Binance)")
    print("═"*55)

    # Тест 1 — хороший сигнал
    print("\n[Тест 1] Хороший сигнал — BTCUSDT LONG, RSI=52, Флаг")
    r1 = filter_one("BTCUSDT", "bull", "Флаг/Вымпел",
                    rsi=52, impulse_pct=14, compression_pct=55,
                    volume_ratio=1.8, vol_declining=True)
    print(r1.full_report())

    # Тест 2 — конфликт RSI
    print("\n[Тест 2] Плохой сигнал — SOLUSDT LONG но RSI=71 (перекуплен)")
    r2 = filter_one("SOLUSDT", "bull", "Симметричный треугольник",
                    rsi=71, impulse_pct=8, compression_pct=30,
                    volume_ratio=1.1, vol_declining=False)
    print(r2.full_report())

    # Тест 3 — короткая позиция
    print("\n[Тест 3] SHORT-сигнал — ETHUSDT SHORT, RSI=62, клин")
    r3 = filter_one("ETHUSDT", "bear", "Восходящий клин (медвежий)",
                    rsi=62, impulse_pct=20, compression_pct=48,
                    volume_ratio=2.0, vol_declining=True)
    print(r3.full_report())

    # Тест с реальной БД
    print("\n[Тест 4] Пакетная фильтрация из БД")
    tmp = tempfile.mktemp(suffix=".db")
    try:
        db = DB(tmp)
        # Добавляем тестовые сигналы
        db.add_signal("BTCUSDT","5m","Флаг/Вымпел","bull",79500,
                      rsi=52, volume_ratio=1.8, score=3.8,
                      impulse_pct=14, compression_pct=55, vol_declining=True,
                      resistance=80000, support=79000,
                      target=82000, stop_level=78500)
        db.add_signal("SOLUSDT","5m","Симметричный треугольник","bull",148,
                      rsi=71, volume_ratio=1.1, score=2.5,
                      impulse_pct=8, compression_pct=30, vol_declining=False,
                      resistance=150, support=146,
                      target=156, stop_level=144)

        stats = run_filter(db, logger, verbose=False)
        print(f"\n  Итого: обработано={stats['processed']}  "
              f"✅ прошли={stats['passed']}  "
              f"❌ отклонены={stats['rejected']}")
        db.close()
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)

    print("\n" + "═"*55)
    print("  Демо завершено")
    print("═"*55 + "\n")
