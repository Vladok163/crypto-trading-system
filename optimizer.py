"""
╔══════════════════════════════════════════════════════════╗
║   OPTIMIZER.PY — оптимизатор параметров                  ║
║                                                          ║
║  Что делает:                                             ║
║    • Читает results из БД (закрытые сделки)              ║
║    • Анализирует какие параметры давали лучший WR и RR   ║
║    • Находит оптимальные значения через grid search      ║
║    • Сравнивает с текущими параметрами                   ║
║    • Если улучшение > порога → обновляет params в БД     ║
║    • Генерирует детальный отчёт                          ║
║                                                          ║
║  Алгоритм:                                               ║
║    1. Segment analysis  — делим сделки на группы         ║
║       по каждому параметру и смотрим где лучше           ║
║    2. Pattern ranking   — какие паттерны работают         ║
║    3. Time analysis     — лучшее время суток             ║
║    4. RSI zones         — оптимальные зоны RSI           ║
║    5. Composite score   — комбинация лучших значений     ║
║    6. Validation        — не меняем если данных мало     ║
╚══════════════════════════════════════════════════════════╝
"""

import sys
import json
import logging
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).parent))
from database import DB

# ─────────────────────────────────────────────
#  КОНФИГУРАЦИЯ
# ─────────────────────────────────────────────

OPT_CFG = {
    # Минимум сделок для запуска оптимизации
    "min_trades_total":     30,
    # Минимум сделок в сегменте чтобы доверять метрике
    "min_trades_segment":    8,

    # Улучшение должно быть хотя бы X% чтобы обновить параметры
    "min_improvement_pct":   3.0,   # % улучшения winrate или avg_r

    # Не брать слишком старые сделки
    "lookback_days":        60,

    # Сколько последних сделок для "живой" метрики
    "recent_trades_n":      20,

    # Grid search — диапазоны перебора
    "grid": {
        "rsi_overbought":       [65, 68, 70, 72, 75],
        "volume_multiplier":    [1.1, 1.2, 1.3, 1.5, 1.8, 2.0],
        "impulse_min_pct":      [4.0, 5.0, 7.0, 10.0, 12.0],
        "compression_min_pct":  [10.0, 15.0, 20.0, 25.0, 30.0],
        "resistance_period":    [10, 15, 20, 25, 30],
        "breakout_pct":         [0.001, 0.002, 0.003, 0.005],
    },

    # Веса метрик при выборе лучшего сегмента
    "metric_weights": {
        "winrate":        0.35,
        "avg_r":          0.35,
        "profit_factor":  0.20,
        "total_r":        0.10,
    },

    # Ограничения — не выходить за эти границы
    "bounds": {
        "rsi_overbought":       (60, 80),
        "volume_multiplier":    (1.0, 3.0),
        "impulse_min_pct":      (3.0, 20.0),
        "compression_min_pct":  (8.0, 40.0),
        "resistance_period":    (8, 35),
        "breakout_pct":         (0.001, 0.01),
    },
}


# ─────────────────────────────────────────────
#  ЗАГРУЗКА И ПОДГОТОВКА ДАННЫХ
# ─────────────────────────────────────────────

def load_results(db: DB, lookback_days: int) -> pd.DataFrame:
    """Загружает закрытые сделки из БД в DataFrame."""
    cutoff = (datetime.now(timezone.utc) - timedelta(days=lookback_days)
              ).strftime("%Y-%m-%d %H:%M:%S")
    rows = db.conn.execute("""
        SELECT
            r.*,
            t.max_profit_pct,
            t.max_drawdown_pct,
            t.candles_held,
            t.exit_reason
        FROM results r
        LEFT JOIN trades t ON r.trade_id = t.id
        WHERE r.exit_time > ?
        ORDER BY r.exit_time ASC
    """, (cutoff,)).fetchall()

    if not rows:
        return pd.DataFrame()

    df = pd.DataFrame([dict(r) for r in rows])

    # Числовые колонки
    num_cols = [
        "pnl_pct","pnl_r","rr_planned","rr_actual",
        "rsi_at_signal","volume_ratio","impulse_pct",
        "compression_pct","score","ai_filter_score",
        "max_profit_pct","max_drawdown_pct","candles_held",
    ]
    for c in num_cols:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")

    df["is_win"] = (df["outcome"] == "win").astype(int)
    return df


# ─────────────────────────────────────────────
#  БАЗОВЫЕ МЕТРИКИ
# ─────────────────────────────────────────────

def calc_metrics(df: pd.DataFrame) -> dict:
    """Считает базовые метрики по набору сделок."""
    if df.empty or len(df) == 0:
        return {
            "n": 0, "winrate": 0, "avg_r": 0,
            "total_r": 0, "profit_factor": 0,
            "composite": 0,
        }

    n         = len(df)
    wins      = df["is_win"].sum()
    winrate   = wins / n * 100
    avg_r     = df["pnl_r"].mean() if "pnl_r" in df else 0
    total_r   = df["pnl_r"].sum()  if "pnl_r" in df else 0

    win_r     = df.loc[df["pnl_r"] > 0, "pnl_r"].sum()
    loss_r    = abs(df.loc[df["pnl_r"] < 0, "pnl_r"].sum())
    pf        = win_r / loss_r if loss_r > 0 else (10.0 if win_r > 0 else 0)

    # Нормализованный composite score (0-100)
    wr_norm   = min(winrate / 70, 1.0)          # 70% WR = макс
    ar_norm   = min(max(avg_r + 1, 0) / 3, 1.0) # avg_r=2 = макс
    pf_norm   = min(pf / 3, 1.0)                # PF=3 = макс
    tr_norm   = min(max(total_r, 0) / (n * 1.5), 1.0)

    w = OPT_CFG["metric_weights"]
    composite = (
        wr_norm  * w["winrate"]
        + ar_norm  * w["avg_r"]
        + pf_norm  * w["profit_factor"]
        + tr_norm  * w["total_r"]
    ) * 100

    return {
        "n":             int(n),
        "winrate":       round(float(winrate), 1),
        "avg_r":         round(float(avg_r), 3),
        "total_r":       round(float(total_r), 3),
        "profit_factor": round(float(pf), 2),
        "composite":     round(float(composite), 1),
    }


# ─────────────────────────────────────────────
#  1. СЕГМЕНТНЫЙ АНАЛИЗ ПАРАМЕТРОВ
# ─────────────────────────────────────────────

def segment_analysis(df: pd.DataFrame, param: str,
                     bins: list, min_n: int) -> list[dict]:
    """
    Делит сделки на сегменты по значению параметра
    и считает метрики для каждого сегмента.
    """
    if param not in df.columns:
        return []

    col = df[param].dropna()
    if col.empty:
        return []

    results = []
    for i in range(len(bins) - 1):
        lo, hi = bins[i], bins[i + 1]
        mask   = (df[param] >= lo) & (df[param] < hi)
        seg    = df[mask]
        if len(seg) < min_n:
            continue
        m = calc_metrics(seg)
        m["range"] = f"{lo}–{hi}"
        m["lo"]    = lo
        m["hi"]    = hi
        results.append(m)

    return sorted(results, key=lambda x: x["composite"], reverse=True)


def find_best_param_range(df: pd.DataFrame, param: str,
                           min_n: int) -> dict | None:
    """Находит лучший диапазон значений для параметра."""
    col = df[param].dropna()
    if col.empty or len(col) < min_n:
        return None

    # Создаём bins по квантилям
    try:
        quantiles = [0, 0.2, 0.4, 0.6, 0.8, 1.0]
        bins = [col.quantile(q) for q in quantiles]
        bins = sorted(set(round(b, 6) for b in bins))
        if len(bins) < 2:
            return None
    except Exception:
        return None

    segs = segment_analysis(df, param, bins, min_n)
    return segs[0] if segs else None


# ─────────────────────────────────────────────
#  2. АНАЛИЗ ПАТТЕРНОВ
# ─────────────────────────────────────────────

def analyze_patterns(df: pd.DataFrame, min_n: int) -> pd.DataFrame:
    """Ранжирует паттерны по composite score."""
    if "pattern" not in df.columns or df.empty:
        return pd.DataFrame()

    rows = []
    for pattern, grp in df.groupby("pattern"):
        if len(grp) < min_n:
            continue
        m = calc_metrics(grp)
        m["pattern"] = pattern
        rows.append(m)

    if not rows:
        return pd.DataFrame()

    return pd.DataFrame(rows).sort_values("composite", ascending=False)


# ─────────────────────────────────────────────
#  3. АНАЛИЗ ВРЕМЕНИ СУТОК
# ─────────────────────────────────────────────

def analyze_time_of_day(df: pd.DataFrame, min_n: int) -> pd.DataFrame:
    """Смотрит в какие часы UTC сигналы работают лучше."""
    if "entry_time" not in df.columns or df.empty:
        return pd.DataFrame()

    df = df.copy()
    df["hour"] = pd.to_datetime(df["entry_time"], utc=True).dt.hour

    rows = []
    for hour, grp in df.groupby("hour"):
        if len(grp) < max(3, min_n // 3):
            continue
        m = calc_metrics(grp)
        m["hour_utc"] = int(hour)
        rows.append(m)

    if not rows:
        return pd.DataFrame()

    return pd.DataFrame(rows).sort_values("composite", ascending=False)


# ─────────────────────────────────────────────
#  4. АНАЛИЗ RSI ЗОН
# ─────────────────────────────────────────────

def analyze_rsi_zones(df: pd.DataFrame, min_n: int) -> dict:
    """
    Находит оптимальный порог RSI отдельно для long и short.
    """
    result = {}
    for direction in ["long", "short"]:
        sub = df[df["direction"] == direction].copy()
        if sub.empty or "rsi_at_signal" not in sub.columns:
            continue
        sub = sub.dropna(subset=["rsi_at_signal"])
        if len(sub) < min_n:
            continue

        best_threshold = None
        best_score     = -1

        # Перебираем пороги RSI
        thresholds = range(55, 80, 3) if direction == "long" else range(20, 45, 3)
        for thr in thresholds:
            if direction == "long":
                seg = sub[sub["rsi_at_signal"] <= thr]
            else:
                seg = sub[sub["rsi_at_signal"] >= thr]

            if len(seg) < max(3, min_n // 2):
                continue

            m = calc_metrics(seg)
            if m["composite"] > best_score:
                best_score     = m["composite"]
                best_threshold = thr
                best_metrics   = m

        if best_threshold is not None:
            result[direction] = {
                "threshold":   best_threshold,
                "composite":   best_score,
                "metrics":     best_metrics,
            }

    return result


# ─────────────────────────────────────────────
#  5. GRID SEARCH ПО ПАРАМЕТРАМ СКАНЕРА
# ─────────────────────────────────────────────

def grid_search(df: pd.DataFrame, current_params: dict,
                min_n: int) -> dict:
    """
    Перебирает значения параметров из OPT_CFG["grid"]
    и находит лучшую комбинацию.

    Для каждого параметра ищем значение при котором
    сделки с этим значением (±) давали лучший composite.
    """
    grid     = OPT_CFG["grid"]
    bounds   = OPT_CFG["bounds"]
    best_params = dict(current_params)
    improvements = {}

    # Маппинг параметра сканера на колонку в results
    param_to_col = {
        "rsi_overbought":       "rsi_at_signal",
        "volume_multiplier":    "volume_ratio",
        "impulse_min_pct":      "impulse_pct",
        "compression_min_pct":  "compression_pct",
    }

    for param, candidates in grid.items():
        col = param_to_col.get(param)
        if col is None or col not in df.columns:
            continue

        col_data = df[col].dropna()
        if col_data.empty:
            continue

        # Для каждого кандидата-порога считаем метрику
        # для сделок которые прошли бы через этот фильтр
        current_val = current_params.get(param, candidates[len(candidates)//2])
        current_m   = None
        best_val    = current_val
        best_score  = -1

        scores = []
        for val in candidates:
            # Проверяем bounds
            lo, hi = bounds.get(param, (None, None))
            if lo and val < lo: continue
            if hi and val > hi: continue

            # Для rsi_overbought: берём сделки с RSI ≤ val (для long)
            # и RSI ≥ (100-val) (для short)
            if param == "rsi_overbought":
                long_mask  = (df["direction"]=="long") & (df["rsi_at_signal"] <= val)
                short_mask = (df["direction"]=="short") & (df["rsi_at_signal"] >= (100-val))
                seg = df[long_mask | short_mask]
            elif param == "volume_multiplier":
                seg = df[df["volume_ratio"] >= val]
            elif param == "impulse_min_pct":
                seg = df[df["impulse_pct"] >= val]
            elif param == "compression_min_pct":
                seg = df[df["compression_pct"] >= val]
            else:
                continue

            if len(seg) < min_n:
                continue

            m = calc_metrics(seg)
            scores.append((val, m["composite"], m))

            if val == current_val or current_m is None:
                current_m = m

            if m["composite"] > best_score:
                best_score = m["composite"]
                best_val   = val
                best_m     = m

        if not scores or current_m is None:
            continue

        # Улучшение?
        improvement = best_score - current_m["composite"]
        if improvement > 0:
            improvements[param] = {
                "old_val":     current_val,
                "new_val":     best_val,
                "old_score":   round(current_m["composite"], 1),
                "new_score":   round(best_score, 1),
                "improvement": round(improvement, 1),
                "old_metrics": current_m,
                "new_metrics": best_m,
            }
            best_params[param] = best_val

    return best_params, improvements


# ─────────────────────────────────────────────
#  6. ВАЛИДАЦИЯ — не меняем если данных мало
#     или улучшение незначительное
# ─────────────────────────────────────────────

def should_update(current_metrics: dict, new_metrics: dict,
                  improvements: dict, cfg: dict) -> tuple[bool, str]:
    """
    Решает стоит ли обновлять параметры.
    Возвращает (bool, reason).
    """
    if not improvements:
        return False, "Улучшений не найдено"

    # Улучшение должно быть значимым
    wr_delta  = new_metrics["winrate"] - current_metrics["winrate"]
    ar_delta  = new_metrics["avg_r"]   - current_metrics["avg_r"]
    threshold = cfg["min_improvement_pct"]

    sig_improvements = {
        k: v for k, v in improvements.items()
        if v["improvement"] >= threshold
    }

    if not sig_improvements:
        return False, (
            f"Улучшения < {threshold}% порога: "
            f"WR Δ={wr_delta:+.1f}% avgR Δ={ar_delta:+.3f}"
        )

    # Не обновляем если новые метрики хуже по обоим показателям
    if wr_delta < -2 and ar_delta < -0.05:
        return False, "Новые параметры ухудшают WR и avgR одновременно"

    reason = (
        f"Значимые улучшения в {len(sig_improvements)} параметрах: "
        + ", ".join(
            f"{k}: {v['old_val']}→{v['new_val']} "
            f"(+{v['improvement']:.1f})"
            for k, v in sig_improvements.items()
        )
    )
    return True, reason


# ─────────────────────────────────────────────
#  ГЛАВНАЯ ФУНКЦИЯ ОПТИМИЗАЦИИ
# ─────────────────────────────────────────────

def run_optimizer(db: DB, logger: logging.Logger,
                  cfg: dict = OPT_CFG,
                  force: bool = False,
                  dry_run: bool = False) -> dict:
    """
    Полный цикл оптимизации.

    force   — запустить даже если мало сделок
    dry_run — только анализ, не сохранять новые параметры
    """
    logger.info("=" * 60)
    logger.info("ОПТИМИЗАТОР: запуск")

    # 1. Загружаем данные
    df = load_results(db, cfg["lookback_days"])
    total = len(df)

    logger.info(f"  Загружено сделок: {total} (за {cfg['lookback_days']} дней)")

    if total < cfg["min_trades_total"] and not force:
        msg = (f"Недостаточно данных: {total} < "
               f"{cfg['min_trades_total']} (мин.). "
               f"Запустите с --force чтобы всё равно оптимизировать.")
        logger.info(f"  {msg}")
        return {"status": "skipped", "reason": msg, "trades": total}

    # 2. Текущие параметры и метрики
    current_params  = db.get_active_params()
    current_metrics = calc_metrics(df)
    recent_metrics  = calc_metrics(df.tail(cfg["recent_trades_n"]))

    logger.info(f"  Текущие метрики (все {total} сделок):")
    logger.info(f"    WR={current_metrics['winrate']}%  "
                f"avgR={current_metrics['avg_r']}  "
                f"PF={current_metrics['profit_factor']}  "
                f"totalR={current_metrics['total_r']}")
    logger.info(f"  Последние {cfg['recent_trades_n']} сделок:")
    logger.info(f"    WR={recent_metrics['winrate']}%  "
                f"avgR={recent_metrics['avg_r']}  "
                f"PF={recent_metrics['profit_factor']}")

    min_n = cfg["min_trades_segment"]
    report = {
        "status":           "analyzed",
        "trades_total":     total,
        "current_metrics":  current_metrics,
        "recent_metrics":   recent_metrics,
        "current_params":   current_params,
    }

    # 3. Анализ паттернов
    logger.info("\n  АНАЛИЗ ПАТТЕРНОВ:")
    pat_df = analyze_patterns(df, min_n=max(3, min_n//2))
    if not pat_df.empty:
        report["pattern_ranking"] = pat_df.to_dict("records")
        for _, row in pat_df.iterrows():
            logger.info(
                f"    {row['pattern']:<35} "
                f"n={row['n']:<4} "
                f"WR={row['winrate']:.1f}%  "
                f"avgR={row['avg_r']:.3f}  "
                f"score={row['composite']:.1f}"
            )
    else:
        logger.info("    Недостаточно данных по паттернам")

    # 4. Анализ времени суток
    logger.info("\n  АНАЛИЗ ВРЕМЕНИ СУТОК (UTC):")
    time_df = analyze_time_of_day(df, min_n=max(3, min_n//3))
    if not time_df.empty:
        report["best_hours"] = time_df.head(5).to_dict("records")
        top5 = time_df.head(5)
        hours_str = ", ".join(
            f"{int(r['hour_utc']):02d}:xx (WR={r['winrate']:.0f}%)"
            for _, r in top5.iterrows()
        )
        logger.info(f"    Лучшие часы: {hours_str}")
    else:
        logger.info("    Недостаточно данных по времени")

    # 5. Анализ RSI зон
    logger.info("\n  АНАЛИЗ RSI ЗОН:")
    rsi_analysis = analyze_rsi_zones(df, min_n=min_n)
    report["rsi_zones"] = rsi_analysis
    for direction, res in rsi_analysis.items():
        logger.info(
            f"    {direction.upper()}: оптимальный порог RSI = "
            f"{res['threshold']}  "
            f"(WR={res['metrics']['winrate']:.1f}%  "
            f"avgR={res['metrics']['avg_r']:.3f})"
        )

    # 6. Сегментный анализ по key-параметрам
    logger.info("\n  СЕГМЕНТНЫЙ АНАЛИЗ ПАРАМЕТРОВ:")
    col_to_param = {
        "rsi_at_signal":   "RSI при сигнале",
        "volume_ratio":    "Объём/средний",
        "impulse_pct":     "Импульс %",
        "compression_pct": "Сжатие %",
        "score":           "Score сканера",
        "ai_filter_score": "AI-filter score",
    }
    segment_report = {}
    for col, name in col_to_param.items():
        best = find_best_param_range(df, col, min_n)
        if best:
            segment_report[col] = best
            logger.info(
                f"    {name:<22} лучший диапазон: {best['range']:<15} "
                f"WR={best['winrate']:.1f}%  avgR={best['avg_r']:.3f}  "
                f"n={best['n']}"
            )
    report["segment_analysis"] = segment_report

    # 7. Grid search → новые параметры
    logger.info("\n  GRID SEARCH:")
    new_params, improvements = grid_search(df, current_params, min_n)

    if improvements:
        for param, imp in improvements.items():
            logger.info(
                f"    {param:<28} "
                f"{imp['old_val']} → {imp['new_val']}  "
                f"score: {imp['old_score']} → {imp['new_score']} "
                f"(+{imp['improvement']:.1f})"
            )
    else:
        logger.info("    Значимых улучшений не найдено")

    report["improvements"] = improvements
    report["new_params"]   = new_params

    # 8. Метрики с новыми параметрами (оценочные)
    # Просто берём сделки которые прошли бы через новые фильтры
    new_df = df.copy()
    if "volume_ratio" in new_df and "volume_multiplier" in new_params:
        new_df = new_df[
            new_df["volume_ratio"] >= new_params["volume_multiplier"]
        ]
    if "impulse_pct" in new_df and "impulse_min_pct" in new_params:
        new_df = new_df[
            new_df["impulse_pct"] >= new_params["impulse_min_pct"]
        ]

    new_metrics = calc_metrics(new_df) if len(new_df) >= 5 else current_metrics
    report["new_metrics"] = new_metrics

    logger.info(f"\n  Прогнозные метрики с новыми параметрами:")
    logger.info(f"    WR:    {current_metrics['winrate']}% → {new_metrics['winrate']}%")
    logger.info(f"    avgR:  {current_metrics['avg_r']} → {new_metrics['avg_r']}")
    logger.info(f"    PF:    {current_metrics['profit_factor']} → {new_metrics['profit_factor']}")

    # 9. Решение — обновлять или нет
    update, reason = should_update(current_metrics, new_metrics, improvements, cfg)
    report["should_update"] = update
    report["update_reason"]  = reason

    logger.info(f"\n  РЕШЕНИЕ: {'✅ ОБНОВИТЬ' if update else '⏸ ОСТАВИТЬ'}")
    logger.info(f"  Причина: {reason}")

    if update and not dry_run:
        ver = db.save_params(
            params          = new_params,
            reason          = "optimizer_run",
            based_on_trades = total,
            prev_stats      = {
                "winrate": current_metrics["winrate"],
                "avg_rr":  current_metrics["avg_r"],
                "total_r": current_metrics["total_r"],
            },
            expected        = {
                "winrate": new_metrics["winrate"],
                "avg_rr":  new_metrics["avg_r"],
            },
        )
        report["new_version"] = ver
        logger.info(f"  Сохранена новая версия параметров: v{ver}")
    elif dry_run:
        logger.info("  [DRY RUN] Параметры не сохранены")

    logger.info("=" * 60)
    return report


# ─────────────────────────────────────────────
#  КРАСИВЫЙ ОТЧЁТ
# ─────────────────────────────────────────────

def print_report(report: dict, db: DB):
    """Выводит полный отчёт оптимизатора в консоль."""

    print(f"\n{'═'*65}")
    print(f"  ОТЧЁТ ОПТИМИЗАТОРА")
    print(f"  {datetime.now().strftime('%Y-%m-%d %H:%M')}")
    print(f"{'═'*65}")

    # Статус
    if report.get("status") == "skipped":
        print(f"\n  ⏸  {report['reason']}\n")
        return

    cm = report.get("current_metrics", {})
    rm = report.get("recent_metrics", {})
    nm = report.get("new_metrics", {})

    # Сводная таблица метрик
    print(f"\n  {'МЕТРИКА':<18} {'ВСЕ СДЕЛКИ':>14} {'ПОСЛЕДНИЕ 20':>14} {'ПРОГНОЗ':>14}")
    print(f"  {'─'*62}")
    metrics_rows = [
        ("Winrate %",      cm.get('winrate',0),      rm.get('winrate',0),      nm.get('winrate',0)),
        ("Avg R",          cm.get('avg_r',0),         rm.get('avg_r',0),        nm.get('avg_r',0)),
        ("Profit Factor",  cm.get('profit_factor',0), rm.get('profit_factor',0),nm.get('profit_factor',0)),
        ("Total R",        cm.get('total_r',0),       rm.get('total_r',0),      nm.get('total_r',0)),
        ("Сделок",         cm.get('n',0),             rm.get('n',0),            nm.get('n',0)),
    ]
    for name, v1, v2, v3 in metrics_rows:
        print(f"  {name:<18} {str(v1):>14} {str(v2):>14} {str(v3):>14}")

    # Рейтинг паттернов
    pat = report.get("pattern_ranking", [])
    if pat:
        print(f"\n  {'─'*65}")
        print(f"  РЕЙТИНГ ПАТТЕРНОВ")
        print(f"  {'─'*65}")
        print(f"  {'ПАТТЕРН':<35} {'N':>4} {'WR%':>6} {'avgR':>7} {'PF':>6} {'SCORE':>7}")
        for p in pat:
            emoji = "⭐" if p['composite'] > 60 else ("✅" if p['composite'] > 40 else "⚠️ ")
            print(
                f"  {emoji} {p['pattern']:<33} "
                f"{p['n']:>4} "
                f"{p['winrate']:>5.1f}% "
                f"{p['avg_r']:>7.3f} "
                f"{p['profit_factor']:>6.2f} "
                f"{p['composite']:>7.1f}"
            )

    # Лучшие часы
    best_h = report.get("best_hours", [])
    if best_h:
        print(f"\n  {'─'*65}")
        print(f"  ЛУЧШИЕ ЧАСЫ UTC")
        print(f"  {'─'*65}")
        for h in best_h[:5]:
            bar = "█" * int(h['composite'] / 10)
            print(f"  {int(h['hour_utc']):02d}:00  {bar:<10} "
                  f"WR={h['winrate']:.0f}%  avgR={h['avg_r']:.3f}  n={h['n']}")

    # RSI зоны
    rsi = report.get("rsi_zones", {})
    if rsi:
        print(f"\n  {'─'*65}")
        print(f"  ОПТИМАЛЬНЫЕ RSI ПОРОГИ")
        print(f"  {'─'*65}")
        for direction, res in rsi.items():
            print(f"  {direction.upper():<8} RSI {'≤' if direction=='long' else '≥'}"
                  f"{res['threshold']}  →  "
                  f"WR={res['metrics']['winrate']:.1f}%  "
                  f"avgR={res['metrics']['avg_r']:.3f}  "
                  f"n={res['metrics']['n']}")

    # Изменения параметров
    impr = report.get("improvements", {})
    if impr:
        print(f"\n  {'─'*65}")
        print(f"  ПРЕДЛАГАЕМЫЕ ИЗМЕНЕНИЯ ПАРАМЕТРОВ")
        print(f"  {'─'*65}")
        for param, imp in impr.items():
            arrow = "→"
            print(f"  {param:<28} {imp['old_val']} {arrow} {imp['new_val']}"
                  f"   score: {imp['old_score']} → {imp['new_score']}"
                  f" (+{imp['improvement']:.1f})")

    # Финальное решение
    print(f"\n  {'═'*65}")
    update = report.get("should_update", False)
    icon   = "✅" if update else "⏸ "
    print(f"  {icon} {'ПАРАМЕТРЫ ОБНОВЛЕНЫ' if update else 'ПАРАМЕТРЫ НЕ ИЗМЕНЕНЫ'}")
    print(f"  {report.get('update_reason','')}")
    if "new_version" in report:
        print(f"  Новая версия: v{report['new_version']}")

    # История версий
    history = db.get_params_history()
    if len(history) > 1:
        print(f"\n  История версий параметров:")
        for h in history[:5]:
            active = " ← ACTIVE" if h["is_active"] else ""
            p = json.loads(h["params_json"])
            print(
                f"  v{h['version']}  [{h['changed_at'][:16]}]  "
                f"{h['changed_reason']:<16}  "
                f"RSI≤{p.get('rsi_overbought','?')}  "
                f"vol≥{p.get('volume_multiplier','?')}x"
                f"{active}"
            )

    print(f"{'═'*65}\n")


# ─────────────────────────────────────────────
#  ТОЧКА ВХОДА
# ─────────────────────────────────────────────

if __name__ == "__main__":
    import argparse, tempfile, os

    p = argparse.ArgumentParser(description="Оптимизатор параметров сканера")
    p.add_argument("--db",       default="trading.db", help="Путь к БД")
    p.add_argument("--dry-run",  action="store_true",
                   help="Только анализ, не сохранять параметры")
    p.add_argument("--force",    action="store_true",
                   help="Запустить даже если мало сделок")
    p.add_argument("--days",     type=int,
                   default=OPT_CFG["lookback_days"],
                   help="Сколько дней истории анализировать")
    p.add_argument("--demo",     action="store_true",
                   help="Запустить демо с генерированными данными")
    args = p.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%H:%M:%S",
    )
    logger = logging.getLogger("optimizer")

    if args.demo:
        print("\n" + "═"*60)
        print("  ДЕМО ОПТИМИЗАТОРА")
        print("  (генерирую синтетические сделки)")
        print("═"*60 + "\n")

        tmp = tempfile.mktemp(suffix=".db")
        try:
            db = DB(tmp)
            db.conn.execute("PRAGMA foreign_keys=OFF")
            np.random.seed(42)
            n_trades = 80

            patterns = [
                "Флаг/Вымпел", "Симметричный треугольник",
                "Нисходящий клин (бычий)", "Восходящий клин (медвежий)",
                "Восходящий треугольник",
            ]
            # Флаг/Вымпел — лучший паттерн в демо
            pattern_win_rates = {
                "Флаг/Вымпел":                 0.68,
                "Симметричный треугольник":     0.55,
                "Нисходящий клин (бычий)":      0.62,
                "Восходящий клин (медвежий)":   0.58,
                "Восходящий треугольник":       0.50,
            }

            now = datetime.now(timezone.utc)
            for i in range(n_trades):
                pat      = np.random.choice(patterns)
                wr       = pattern_win_rates[pat]
                is_win   = np.random.random() < wr
                rsi      = np.random.uniform(35, 75)
                vol_r    = np.random.uniform(0.8, 3.0)
                imp_pct  = np.random.uniform(3, 25)
                comp_pct = np.random.uniform(10, 70)
                direction = np.random.choice(["long","short"])

                # Более высокий объём → выше WR (для grid search)
                if vol_r > 1.5:
                    is_win = np.random.random() < (wr + 0.10)
                # RSI в нейтральной зоне → лучше
                if direction == "long" and rsi < 60:
                    is_win = np.random.random() < (wr + 0.08)
                if direction == "short" and rsi > 40:
                    is_win = np.random.random() < (wr + 0.08)

                pnl_r = np.random.uniform(1.2, 2.5) if is_win else np.random.uniform(-1.1, -0.5)
                pnl_pct = pnl_r * 1.5
                outcome = "win" if is_win else "loss"
                entry_dt = (now - timedelta(
                    days=np.random.uniform(0, OPT_CFG["lookback_days"])
                )).strftime("%Y-%m-%d %H:%M:%S")

                db.conn.execute("""
                    INSERT INTO results
                      (trade_id, signal_id, symbol, timeframe, pattern, direction,
                       entry_time, exit_time, outcome, pnl_pct, pnl_r,
                       rr_planned, rr_actual, candles_to_exit,
                       rsi_at_signal, volume_ratio, impulse_pct,
                       compression_pct, score, params_version)
                    VALUES
                      (?,NULL,?,?,?,?,  ?,datetime('now'),?,?,?,  ?,?,?,  ?,?,?,  ?,?,1)
                """, (
                    i+1,
                    np.random.choice(["BTCUSDT","ETHUSDT","SOLUSDT","BNBUSDT"]),
                    np.random.choice(["5m","15m"]),
                    pat, direction,
                    entry_dt,
                    outcome, round(pnl_pct,3), round(pnl_r,3),
                    round(np.random.uniform(1.5,2.5),2),
                    round(pnl_r,3),
                    int(np.random.uniform(5,40)),
                    round(rsi,1), round(vol_r,2), round(imp_pct,1),
                    round(comp_pct,1),
                    round(np.random.uniform(2,5),2),
                ))
            db.conn.commit()
            print(f"  Сгенерировано {n_trades} синтетических сделок\n")

            cfg = OPT_CFG.copy()
            cfg["lookback_days"] = 90

            report = run_optimizer(db, logger, cfg, force=True, dry_run=args.dry_run)
            print_report(report, db)
            db.close()
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)

    else:
        cfg = OPT_CFG.copy()
        cfg["lookback_days"] = args.days
        db     = DB(args.db)
        report = run_optimizer(
            db, logger, cfg,
            force   = args.force,
            dry_run = args.dry_run,
        )
        print_report(report, db)
        db.close()
