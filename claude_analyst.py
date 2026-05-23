import os
os.environ["ANTHROPIC_API_KEY"] = "YOUR_ANTHROPIC_API_KEY"
"""
╔══════════════════════════════════════════════════════════╗
║   CLAUDE_ANALYST.PY — AI-аналитик результатов            ║
║                                                          ║
║  Отличие от optimizer.py:                                ║
║    optimizer.py  → механический grid search              ║
║    claude_analyst → Claude видит всю картину целиком     ║
║                     и объясняет ПОЧЕМУ эти параметры     ║
║                                                          ║
║  Что делает:                                             ║
║    1. Собирает полную статистику из trading.db           ║
║       (WR по паттернам, часам, RSI зонам, объёму)        ║
║    2. Отправляет в Claude API одним большим промптом      ║
║    3. Получает новые параметры + подробное объяснение     ║
║    4. Сохраняет в params_history если улучшение есть     ║
║    5. Шлёт отчёт в Telegram                              ║
║                                                          ║
║  Запуск:                                                 ║
║    python claude_analyst.py            # полный анализ   ║
║    python claude_analyst.py --dry-run  # без сохранения  ║
║    python claude_analyst.py --demo     # без API         ║
║    python claude_analyst.py --days 14  # период анализа  ║
╚══════════════════════════════════════════════════════════╝
"""

import os
import sys
import json
import logging
import argparse
from datetime import datetime, timezone, timedelta
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).parent))
from database import DB

# ─────────────────────────────────────────────
#  КОНФИГ
# ─────────────────────────────────────────────

ANALYST_CFG = {
    "api_key":    "",                        # или env ANTHROPIC_API_KEY
    "model":      "claude-sonnet-4-5",
    "max_tokens": 2000,

    "lookback_days":       30,               # период анализа
    "min_trades_required": 15,               # мин. сделок для анализа
    "min_improvement_pct":  2.0,             # мин. % улучшения для обновления

    # Telegram (опционально)
    "telegram_token":   "",
    "telegram_chat_id": "",

    "log_file":  "analyst_log.txt",
    "log_level": "INFO",
}

ANTHROPIC_API = "https://api.anthropic.com/v1/messages"

# Границы параметров — Claude не может выйти за них
PARAM_BOUNDS = {
    # ── Параметры сканера ────────────────────
    "resistance_period":    (8,    35),
    "breakout_pct":         (0.001, 0.008),
    "volume_multiplier":    (1.0,  3.0),
    "volume_avg_period":    (10,   30),
    "rsi_period":           (10,   21),
    "rsi_overbought":       (60,   80),
    "impulse_min_pct":      (3.0,  20.0),
    "compression_min_pct":  (8.0,  40.0),
    "consol_window_min":    (10,   25),
    "consol_window_max":    (20,   40),

    # ── Веса скорера (w_ prefix) ─────────────
    # Технические факторы
    "w_rsi_zone":           (3,  15),
    "w_volume_level":       (3,  15),
    "w_volume_trend":       (2,  10),
    "w_atr_normal":         (2,  10),
    "w_price_momentum":     (2,  10),
    "w_spread_ok":          (1,   8),
    # Паттерн
    "w_pattern_quality":    (3,  15),
    "w_impulse_strength":   (2,  12),
    "w_compression_depth":  (2,  12),
    # Рыночный контекст
    "w_btc_trend_align":    (3,  15),
    "w_btc_volume":         (1,   8),
    "w_session_quality":    (2,  12),
    # История монеты
    "w_symbol_winrate":     (2,  12),
    "w_symbol_no_stops":    (1,  10),
    "w_symbol_liquidity":   (1,   8),
    # Структура входа
    "w_rr_quality":         (2,  10),
    "w_breakout_proximity": (1,   6),
    "w_no_recent_signal":   (1,   5),

    # ── Порог скорера ────────────────────────
    "min_total_score":      (40,  80),
}


# ─────────────────────────────────────────────
#  ЗАГРУЗКА СВЕЧЕЙ ИЗ raw_json
# ─────────────────────────────────────────────

def load_candle_examples(db: DB, cutoff: str,
                          n_each: int = 5) -> dict:
    """
    Загружает реальные свечи для лучших и худших сделок.
    Берёт raw_json из signals таблицы.
    Возвращает примеры для Claude.
    """
    # Топ N выигрышных сделок с наибольшим R
    wins = db.conn.execute("""
        SELECT r.pnl_r, r.pattern, r.direction, r.rsi_at_signal,
               r.impulse_pct, r.volume_ratio, s.raw_json,
               t.symbol, t.timeframe
        FROM results r
        LEFT JOIN trades  t ON r.trade_id  = t.id
        LEFT JOIN signals s ON r.signal_id = s.id
        WHERE r.outcome = 'win'
          AND r.exit_time > ?
          AND s.raw_json IS NOT NULL
        ORDER BY r.pnl_r DESC
        LIMIT ?
    """, (cutoff, n_each)).fetchall()

    # Топ N проигрышных сделок
    losses = db.conn.execute("""
        SELECT r.pnl_r, r.pattern, r.direction, r.rsi_at_signal,
               r.impulse_pct, r.volume_ratio, s.raw_json,
               t.symbol, t.timeframe
        FROM results r
        LEFT JOIN trades  t ON r.trade_id  = t.id
        LEFT JOIN signals s ON r.signal_id = s.id
        WHERE r.outcome = 'loss'
          AND r.exit_time > ?
          AND s.raw_json IS NOT NULL
        ORDER BY r.pnl_r ASC
        LIMIT ?
    """, (cutoff, n_each)).fetchall()

    def extract(rows):
        result = []
        for row in rows:
            row = dict(row)
            raw = row.get("raw_json")
            if not raw:
                continue
            try:
                data = json.loads(raw) if isinstance(raw, str) else raw
                candles = data.get("candles", [])
                if not candles:
                    continue
                # Компактное описание паттерна свечей
                last_5 = candles[-5:]
                highs  = [c[1] for c in last_5]
                lows   = [c[2] for c in last_5]
                closes = [c[3] for c in last_5]
                vols   = [c[4] for c in last_5]
                avg_vol = sum(vols) / len(vols) if vols else 1

                result.append({
                    "symbol":    row.get("symbol", "?"),
                    "timeframe": row.get("timeframe", "?"),
                    "pattern":   row.get("pattern", "?"),
                    "direction": row.get("direction", "?"),
                    "pnl_r":     round(row["pnl_r"], 3),
                    "rsi":       row.get("rsi_at_signal"),
                    "impulse":   row.get("impulse_pct"),
                    "vol_ratio": row.get("volume_ratio"),
                    # Характеристики последних 5 свечей
                    "last5_range_pct": round(
                        (max(highs) - min(lows)) / min(lows) * 100
                        if min(lows) > 0 else 0, 2),
                    "last5_vol_trend": (
                        "↑" if vols[-1] > avg_vol * 1.2
                        else "↓" if vols[-1] < avg_vol * 0.8
                        else "→"),
                    "price_direction": (
                        "↑" if closes[-1] > closes[0]
                        else "↓"),
                    # Сырые свечи — Claude видит их напрямую
                    "candles_ohlcv": last_5,
                    "total_candles":  len(candles),
                })
            except Exception:
                continue
        return result

    return {
        "wins":   extract(wins),
        "losses": extract(losses),
    }


def format_candle_examples(examples: dict) -> str:
    """Форматирует примеры свечей для промпта."""
    if not examples.get("wins") and not examples.get("losses"):
        return "  Данные свечей пока не сохранены (появятся после следующего скана)"

    lines = []

    if examples.get("wins"):
        lines.append("ПОБЕДНЫЕ СДЕЛКИ (последние 5 свечей перед входом):" )
        for ex in examples["wins"]:
            lines.append(
                f"  ✅ {ex['symbol']} {ex['timeframe']} "
                f"{ex['pattern']} {ex['direction']} "
                f"R={ex['pnl_r']:+.2f}  "
                f"RSI={ex['rsi']}  импульс={ex['impulse']}%  "
                f"vol={ex['vol_ratio']}x"
            )
            lines.append(
                f"     Диапазон последних 5 свечей: {ex['last5_range_pct']}%  "
                f"Объём: {ex['last5_vol_trend']}  "
                f"Цена: {ex['price_direction']}"
            )
            # Компактная таблица свечей [O, H, L, C, V]
            lines.append("     Свечи [Open High Low Close Volume]:")
            for c in ex["candles_ohlcv"]:
                lines.append(f"       {c[0]:.6g}  {c[1]:.6g}  {c[2]:.6g}  {c[3]:.6g}  {c[4]:.0f}")

    if examples.get("losses"):
        lines.append("" )
        lines.append("ПРОИГРЫШНЫЕ СДЕЛКИ (последние 5 свечей перед входом):")
        for ex in examples["losses"]:
            lines.append(
                f"  ❌ {ex['symbol']} {ex['timeframe']} "
                f"{ex['pattern']} {ex['direction']} "
                f"R={ex['pnl_r']:+.2f}  "
                f"RSI={ex['rsi']}  импульс={ex['impulse']}%  "
                f"vol={ex['vol_ratio']}x"
            )
            lines.append(
                f"     Диапазон последних 5 свечей: {ex['last5_range_pct']}%  "
                f"Объём: {ex['last5_vol_trend']}  "
                f"Цена: {ex['price_direction']}"
            )
            lines.append("     Свечи [Open High Low Close Volume]:")
            for c in ex["candles_ohlcv"]:
                lines.append(f"       {c[0]:.6g}  {c[1]:.6g}  {c[2]:.6g}  {c[3]:.6g}  {c[4]:.0f}")

    return chr(10).join(lines)


# ─────────────────────────────────────────────
#  СБОР СТАТИСТИКИ ИЗ БД
# ─────────────────────────────────────────────

def collect_stats(db: DB, days: int) -> dict:
    """
    Собирает всю аналитику из БД за последние N дней.
    Это и есть «взгляд» Claude на торговлю.
    """
    cutoff = (datetime.now(timezone.utc) - timedelta(days=days)
              ).strftime("%Y-%m-%d %H:%M:%S")

    # ── Общая статистика ────────────────────
    rows = db.conn.execute("""
        SELECT r.outcome, r.pnl_r, r.pnl_pct, r.rr_planned, r.rr_actual,
               r.candles_to_exit, t.exit_reason, r.direction,
               r.rsi_at_signal, r.volume_ratio, r.impulse_pct,
               r.compression_pct, r.score, r.ai_filter_score
        FROM results r
        LEFT JOIN trades t ON r.trade_id = t.id
        WHERE r.exit_time > ?
    """, (cutoff,)).fetchall()

    if not rows:
        return {"total": 0}

    rows = [dict(r) for r in rows]
    total  = len(rows)
    wins   = [r for r in rows if r["outcome"] == "win"]
    losses = [r for r in rows if r["outcome"] == "loss"]
    rs     = [r["pnl_r"] for r in rows if r["pnl_r"] is not None]
    win_r  = sum(r for r in rs if r > 0)
    loss_r = abs(sum(r for r in rs if r < 0))

    general = {
        "total":          total,
        "wins":           len(wins),
        "losses":         len(losses),
        "winrate":        round(len(wins) / total * 100, 1),
        "avg_r":          round(sum(rs) / len(rs), 3) if rs else 0,
        "total_r":        round(sum(rs), 3),
        "profit_factor":  round(win_r / loss_r, 2) if loss_r > 0 else 0,
        "avg_candles":    round(sum(r["candles_to_exit"] or 0
                                   for r in rows) / total, 1),
    }

    # ── По паттернам ────────────────────────
    patterns = {}
    for r in rows:
        p = db.conn.execute(
            "SELECT pattern FROM signals WHERE id=?",
            (r.get("signal_id"),)
        ).fetchone()
        pat = (p[0] if p else "unknown") if r.get("signal_id") else "unknown"

        # Берём pattern из results напрямую
        pat = "unknown"
        res_row = db.conn.execute(
            "SELECT pattern FROM results WHERE pnl_r=? AND direction=? LIMIT 1",
            (r["pnl_r"], r["direction"])
        ).fetchone()
        if res_row:
            pat = res_row[0]

    # Проще через прямой запрос
    pat_rows = db.conn.execute("""
        SELECT pattern, direction,
               COUNT(*) as n,
               SUM(CASE WHEN outcome='win' THEN 1 ELSE 0 END) as wins,
               ROUND(AVG(pnl_r), 3) as avg_r,
               ROUND(SUM(pnl_r), 3) as total_r,
               ROUND(AVG(rsi_at_signal), 1) as avg_rsi,
               ROUND(AVG(volume_ratio), 2) as avg_vol,
               ROUND(AVG(candles_to_exit), 1) as avg_candles
        FROM results
        WHERE exit_time > ?
        GROUP BY pattern, direction
        HAVING n >= 2
        ORDER BY total_r DESC
    """, (cutoff,)).fetchall()

    patterns = []
    for p in pat_rows:
        d = dict(p)
        d["winrate"] = round(d["wins"] / d["n"] * 100, 1) if d["n"] > 0 else 0
        patterns.append(d)

    # ── По часам UTC ────────────────────────
    hour_rows = db.conn.execute("""
        SELECT CAST(strftime('%H', entry_time) AS INTEGER) as hour,
               COUNT(*) as n,
               SUM(CASE WHEN outcome='win' THEN 1 ELSE 0 END) as wins,
               ROUND(AVG(pnl_r), 3) as avg_r
        FROM results
        WHERE exit_time > ?
        GROUP BY hour
        HAVING n >= 2
        ORDER BY avg_r DESC
    """, (cutoff,)).fetchall()

    hours = []
    for h in hour_rows:
        d = dict(h)
        d["winrate"] = round(d["wins"] / d["n"] * 100, 1)
        hours.append(d)

    # ── RSI зоны ────────────────────────────
    rsi_rows = db.conn.execute("""
        SELECT
          CASE
            WHEN rsi_at_signal < 35 THEN 'oversold (<35)'
            WHEN rsi_at_signal < 45 THEN 'low (35-45)'
            WHEN rsi_at_signal < 55 THEN 'neutral (45-55)'
            WHEN rsi_at_signal < 65 THEN 'mid (55-65)'
            WHEN rsi_at_signal < 75 THEN 'high (65-75)'
            ELSE 'overbought (>75)'
          END as rsi_zone,
          COUNT(*) as n,
          SUM(CASE WHEN outcome='win' THEN 1 ELSE 0 END) as wins,
          ROUND(AVG(pnl_r), 3) as avg_r,
          ROUND(AVG(rsi_at_signal), 1) as avg_rsi
        FROM results
        WHERE exit_time > ? AND rsi_at_signal IS NOT NULL
        GROUP BY rsi_zone
        HAVING n >= 2
        ORDER BY avg_r DESC
    """, (cutoff,)).fetchall()

    rsi_zones = []
    for r in rsi_rows:
        d = dict(r)
        d["winrate"] = round(d["wins"] / d["n"] * 100, 1)
        rsi_zones.append(d)

    # ── Объём зоны ──────────────────────────
    vol_rows = db.conn.execute("""
        SELECT
          CASE
            WHEN volume_ratio < 1.2 THEN 'low (<1.2x)'
            WHEN volume_ratio < 1.5 THEN 'normal (1.2-1.5x)'
            WHEN volume_ratio < 2.0 THEN 'good (1.5-2.0x)'
            ELSE 'high (>2.0x)'
          END as vol_zone,
          COUNT(*) as n,
          SUM(CASE WHEN outcome='win' THEN 1 ELSE 0 END) as wins,
          ROUND(AVG(pnl_r), 3) as avg_r
        FROM results
        WHERE exit_time > ? AND volume_ratio IS NOT NULL
        GROUP BY vol_zone
        HAVING n >= 2
        ORDER BY avg_r DESC
    """, (cutoff,)).fetchall()

    vol_zones = []
    for r in vol_rows:
        d = dict(r)
        d["winrate"] = round(d["wins"] / d["n"] * 100, 1)
        vol_zones.append(d)

    # ── Импульс ─────────────────────────────
    imp_rows = db.conn.execute("""
        SELECT
          CASE
            WHEN impulse_pct < 7  THEN 'weak (<7%)'
            WHEN impulse_pct < 12 THEN 'medium (7-12%)'
            WHEN impulse_pct < 20 THEN 'strong (12-20%)'
            ELSE 'very strong (>20%)'
          END as imp_zone,
          COUNT(*) as n,
          SUM(CASE WHEN outcome='win' THEN 1 ELSE 0 END) as wins,
          ROUND(AVG(pnl_r), 3) as avg_r,
          ROUND(AVG(impulse_pct), 1) as avg_impulse
        FROM results
        WHERE exit_time > ? AND impulse_pct IS NOT NULL
        GROUP BY imp_zone
        HAVING n >= 2
        ORDER BY avg_r DESC
    """, (cutoff,)).fetchall()

    impulse_zones = []
    for r in imp_rows:
        d = dict(r)
        d["winrate"] = round(d["wins"] / d["n"] * 100, 1)
        impulse_zones.append(d)

    # ── Причины выхода ───────────────────────
    exit_rows = db.conn.execute("""
        SELECT t.exit_reason,
               COUNT(*) as n,
               ROUND(AVG(r.pnl_r), 3) as avg_r
        FROM results r
        LEFT JOIN trades t ON r.trade_id = t.id
        WHERE r.exit_time > ?
        GROUP BY t.exit_reason
    """, (cutoff,)).fetchall()

    exit_reasons = [dict(r) for r in exit_rows]

    # ── Кривая капитала (последние 20 сделок) ─
    equity_rows = db.conn.execute("""
        SELECT pnl_r, outcome, exit_time
        FROM results
        WHERE exit_time > ?
        ORDER BY exit_time ASC
        LIMIT 20
    """, (cutoff,)).fetchall()

    equity_curve = []
    cumulative   = 0
    for r in equity_rows:
        cumulative += r["pnl_r"] or 0
        equity_curve.append(round(cumulative, 3))

    # ── Свечи для примеров ──────────────────────
    candle_examples = load_candle_examples(db, cutoff)

    # ── Отклонённые сигналы AI-фильтром ────────
    rej_rows = db.conn.execute("""
        SELECT pattern, direction,
               COUNT(*) as n,
               ROUND(AVG(ai_filter_score), 2) as avg_ai_score,
               ROUND(AVG(score), 2) as avg_scanner_score
        FROM signals
        WHERE status = 'rejected' AND signal_time > ?
        GROUP BY pattern, direction ORDER BY n DESC
    """, (cutoff,)).fetchall()

    fs_row = db.conn.execute("""
        SELECT COUNT(*) as total_signals,
               SUM(CASE WHEN status='traded'   THEN 1 ELSE 0 END) as traded,
               SUM(CASE WHEN status='rejected' THEN 1 ELSE 0 END) as rejected,
               SUM(CASE WHEN status='filtered' THEN 1 ELSE 0 END) as filtered,
               ROUND(AVG(CASE WHEN status='rejected' THEN ai_filter_score END),2) as avg_rej_score,
               ROUND(AVG(CASE WHEN status='traded'   THEN ai_filter_score END),2) as avg_trade_score
        FROM signals WHERE signal_time > ?
    """, (cutoff,)).fetchone()

    # ── Текущие веса скорера ─────────────────
    from signal_scorer import DEFAULT_CFG
    db_params = db.get_active_params()
    # Веса групп и подгрупп из нового скорера
    scorer_weight_keys = [k for k in DEFAULT_CFG if k.startswith(("gw_","tw_","pw_","mw_","fw_","hw_","ib_","rm_"))]
    current_scorer_weights = {
        k: db_params.get(k, DEFAULT_CFG[k])
        for k in scorer_weight_keys
    }
    current_scorer_threshold = db_params.get(
        "prob_threshold",
        DEFAULT_CFG["prob_threshold"]
    )

    # ── Текущие параметры ────────────────────
    current_params  = db.get_active_params()
    params_version  = db._active_params_version()

    return {
        "period_days":       days,
        "total":             total,
        "general":           general,
        "patterns":          patterns,
        "hours_utc":         hours,
        "rsi_zones":         rsi_zones,
        "vol_zones":         vol_zones,
        "impulse_zones":     impulse_zones,
        "exit_reasons":      exit_reasons,
        "equity_curve":      equity_curve,
        "candle_examples":   candle_examples,
        "rejected_patterns": [dict(r) for r in rej_rows],
        "filter_summary":    dict(fs_row) if fs_row else {},
        "current_params":          current_params,
        "current_scorer_weights":  current_scorer_weights,
        "current_scorer_threshold": current_scorer_threshold,
        "params_version":    params_version,
    }


# ─────────────────────────────────────────────
#  ПОСТРОЕНИЕ ПРОМПТА
# ─────────────────────────────────────────────

def build_analyst_prompt(stats: dict) -> str:
    """
    Строит полный аналитический промпт для Claude.
    Claude получает ВСЮ статистику и должен сделать выводы.
    """
    g = stats["general"]

    # Форматирование таблиц
    def fmt_table(rows: list, cols: list) -> str:
        if not rows:
            return "  нет данных\n"
        header = "  " + "  ".join(f"{c:<20}" for c in cols)
        lines  = [header, "  " + "─" * (len(cols) * 22)]
        for r in rows[:8]:
            line = "  " + "  ".join(
                f"{str(r.get(c, '')):<20}" for c in cols
            )
            lines.append(line)
        return "\n".join(lines) + "\n"

    # Кривая капитала
    eq = stats.get("equity_curve", [])
    eq_str = " → ".join(
        f"{'+' if v >= 0 else ''}{v:.1f}R" for v in eq[-10:]
    ) if eq else "нет данных"
    trend = "↑ растёт" if (len(eq) >= 2 and eq[-1] > eq[0]) else "↓ падает"

    # Свечи для промпта
    candle_block = format_candle_examples(
        stats.get("candle_examples", {})
    )

    # Вычисляем блоки для промпта
    fs = stats.get("filter_summary", {})
    ts = fs.get("total_signals") or 0
    tr = fs.get("traded") or 0
    pr = round(tr / max(ts, 1) * 100, 1)
    filter_block = (
        "  Всего сигналов:          " + str(ts) + chr(10) +
        "  Отклонено AI-фильтром:   " + str(fs.get("rejected",0)) + chr(10) +
        "  Прошли → открыты сделки: " + str(tr) + " (" + str(pr) + "%)" + chr(10) +
        "  Avg score отклонённых:   " + str(fs.get("avg_rej_score","?")) + chr(10) +
        "  Avg score принятых:      " + str(fs.get("avg_trade_score","?"))
    ) if ts > 0 else "  нет данных"

    rej = stats.get("rejected_patterns", [])
    rejected_block = (
        fmt_table(rej, ["pattern","direction","n","avg_ai_score","avg_scanner_score"])
        if rej else "  нет отклонённых сигналов"
    )

    prompt = f"""Ты — опытный квантовый аналитик криптотрейдинга.
Перед тобой полная статистика автоматической торговой системы за последние {stats['period_days']} дней.
Твоя задача: проанализировать данные и предложить оптимальные параметры сканера.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
ОБЩАЯ СТАТИСТИКА ({g['total']} сделок)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Побед / Потерь:    {g['wins']} / {g['losses']}
Winrate:           {g['winrate']}%
Средний R:         {g['avg_r']}
Суммарный R:       {g['total_r']}
Profit Factor:     {g['profit_factor']}
Средне свечей:     {g['avg_candles']}
Кривая капитала:   {eq_str}
Тренд:             {trend}

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
РЕЗУЛЬТАТЫ ПО ПАТТЕРНАМ
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
{fmt_table(stats['patterns'], ['pattern','direction','n','winrate','avg_r','total_r','avg_rsi','avg_vol'])}

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
РЕЗУЛЬТАТЫ ПО ЧАСАМ UTC
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
{fmt_table(stats['hours_utc'], ['hour','n','winrate','avg_r'])}

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
RSI ЗОНЫ ПРИ ВХОДЕ
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
{fmt_table(stats['rsi_zones'], ['rsi_zone','n','winrate','avg_r','avg_rsi'])}

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
ЗОНЫ ОБЪЁМА (X среднего)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
{fmt_table(stats['vol_zones'], ['vol_zone','n','winrate','avg_r'])}

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
ЗОНЫ ИМПУЛЬСА (% до консолидации)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
{fmt_table(stats['impulse_zones'], ['imp_zone','n','winrate','avg_r','avg_impulse'])}

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
ПРИЧИНЫ ЗАКРЫТИЯ СДЕЛОК
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
{fmt_table(stats['exit_reasons'], ['exit_reason','n','avg_r'])}

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
ТЕКУЩИЕ ПАРАМЕТРЫ СКАНЕРА (v{stats['params_version']})
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
{json.dumps(stats['current_params'], indent=2, ensure_ascii=False)}

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
ТЕКУЩИЕ ВЕСА СКОРЕРА (порог {stats['current_scorer_threshold']}/100)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
{json.dumps(stats['current_scorer_weights'], indent=2, ensure_ascii=False)}

Эти веса определяют важность каждого фактора в итоговом score 0-100.
Ты можешь менять их добавив в params с префиксом w_ (например w_rsi_zone: 12).
Также можешь менять порог min_total_score (сейчас {stats['current_scorer_threshold']}).

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
ДОПУСТИМЫЕ ДИАПАЗОНЫ ПАРАМЕТРОВ (не выходи за них)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
{json.dumps(PARAM_BOUNDS, indent=2)}

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
РЕАЛЬНЫЕ СВЕЧИ — ПРИМЕРЫ СДЕЛОК
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
{candle_block}

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
ВОРОНКА ФИЛЬТРАЦИИ
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
{filter_block}

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
ОТКЛОНЁННЫЕ ПАТТЕРНЫ (AI-фильтр не пропустил)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
{rejected_block}
Если avg_ai_score близко к порогу прохождения — фильтр возможно слишком строгий.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
ЗАДАЧА
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
На основе ВСЕХ данных выше:

1. Определи что работает, а что нет
2. Найди закономерности (лучшие паттерны, часы, RSI зоны, объём)
3. Предложи новые параметры которые отсекут плохие сигналы и оставят хорошие
4. Объясни логику каждого изменения

Ответь СТРОГО в этом JSON формате (только JSON, без текста до и после):
{{
  "params": {{
    "resistance_period": <int>,
    "breakout_pct": <float>,
    "volume_multiplier": <float>,
    "volume_avg_period": <int>,
    "rsi_period": <int>,
    "rsi_overbought": <float>,
    "impulse_min_pct": <float>,
    "compression_min_pct": <float>,
    "consol_window_min": <int>,
    "consol_window_max": <int>
  }},
  "best_patterns": ["<паттерн1>", "<паттерн2>"],
  "worst_patterns": ["<паттерн>"],
  "best_hours_utc": [<час1>, <час2>, <час3>],
  "avoid_hours_utc": [<час>],
  "key_findings": [
    "<вывод 1 — конкретный с числами>",
    "<вывод 2>",
    "<вывод 3>",
    "<вывод 4>"
  ],
  "param_changes": {{
    "<название_параметра>": {{
      "old": <старое значение>,
      "new": <новое значение>,
      "reason": "<почему именно это — со ссылкой на данные>"
    }},
    "w_btc_trend_align": {{
      "old": 8,
      "new": 12,
      "reason": "пример: сделки против BTC тренда дали WR=20%, увеличиваю вес"
    }}
  }},
  "scorer_threshold_change": {{
    "old": <текущий порог>,
    "new": <новый порог или null если не менять>,
    "reason": "<обоснование>"
  }},
  "overall_assessment": "<одна фраза — общий вывод о состоянии системы>",
  "confidence": "<HIGH|MEDIUM|LOW>",
  "estimated_winrate_improvement": <число в процентах, может быть 0>
}}

Будь конкретным. Каждый вывод должен опираться на данные из таблиц выше.
Если данных мало или паттерн виден нечётко — скажи об этом в reason.
"""
    return prompt


# ─────────────────────────────────────────────
#  ВЫЗОВ CLAUDE API
# ─────────────────────────────────────────────

def call_claude(prompt: str, cfg: dict) -> dict:
    """Отправляет промпт в Claude, возвращает распарсенный JSON."""
    api_key = cfg.get("api_key") or os.environ.get("ANTHROPIC_API_KEY", "")
    if not api_key:
        raise ValueError(
            "Нет API ключа!\n"
            "Windows: $env:ANTHROPIC_API_KEY = 'sk-ant-...'\n"
            "Ключ: https://console.anthropic.com/settings/keys"
        )

    r = requests.post(
        ANTHROPIC_API,
        headers={
            "x-api-key":         api_key,
            "anthropic-version": "2023-06-01",
            "content-type":      "application/json",
        },
        json={
            "model":      cfg["model"],
            "max_tokens": cfg["max_tokens"],
            "messages":   [{"role": "user", "content": prompt}],
        },
        timeout=60,
    )

    if r.status_code == 401:
        raise ValueError("Неверный API ключ")
    if r.status_code == 429:
        raise RuntimeError("Rate limit — подожди минуту")
    if r.status_code != 200:
        raise RuntimeError(f"API ошибка {r.status_code}: {r.text[:300]}")

    raw = r.json()["content"][0]["text"].strip()

    # Чистим markdown-обёртку если есть
    if "```" in raw:
        parts = raw.split("```")
        for part in parts:
            part = part.strip()
            if part.startswith("json"):
                part = part[4:].strip()
            try:
                return json.loads(part)
            except json.JSONDecodeError:
                continue

    return json.loads(raw)


# ─────────────────────────────────────────────
#  ВАЛИДАЦИЯ ПАРАМЕТРОВ
# ─────────────────────────────────────────────

def validate_params(params: dict, logger: logging.Logger) -> dict:
    """
    Проверяет что Claude не вышел за допустимые границы.
    Если вышел — обрезает до границы и логирует.
    """
    validated = {}
    for key, value in params.items():
        if key not in PARAM_BOUNDS:
            validated[key] = value
            continue

        lo, hi = PARAM_BOUNDS[key]
        original = value

        # Приводим к нужному типу
        if isinstance(lo, int):
            value = int(round(value))
        else:
            value = round(float(value), 4)

        # Обрезаем по границам
        value = max(lo, min(hi, value))

        if value != original:
            logger.warning(
                f"  Параметр {key}: {original} → {value} "
                f"(обрезан до [{lo}, {hi}])"
            )
        validated[key] = value

    return validated


# ─────────────────────────────────────────────
#  ФОРМАТИРОВАНИЕ ОТЧЁТА
# ─────────────────────────────────────────────

def format_report(analysis: dict, stats: dict,
                  saved: bool, new_version: int | None) -> str:
    """Красивый отчёт для консоли и Telegram."""

    g    = stats["general"]
    par  = analysis.get("param_changes", {})
    find = analysis.get("key_findings", [])

    changes_text = ""
    if par:
        lines = []
        for name, ch in par.items():
            arrow = "→"
            lines.append(
                f"  {name:<28} {ch['old']} {arrow} {ch['new']}\n"
                f"    → {ch.get('reason', '')}"
            )
        changes_text = "\n".join(lines)
    else:
        changes_text = "  Изменений не предложено"

    findings_text = "\n".join(
        f"  • {f}" for f in find
    ) if find else "  нет выводов"

    best_pat  = ", ".join(analysis.get("best_patterns", []))
    worst_pat = ", ".join(analysis.get("worst_patterns", []))
    best_h    = analysis.get("best_hours_utc", [])
    avoid_h   = analysis.get("avoid_hours_utc", [])

    saved_line = (
        f"  Параметры сохранены → v{new_version}"
        if saved else
        "  Параметры НЕ сохранены (dry-run или нет улучшения)"
    )

    return f"""
{'═'*60}
  ОТЧЁТ AI-АНАЛИТИКА
  {datetime.now().strftime('%Y-%m-%d %H:%M')}
{'═'*60}

  Период: {stats['period_days']} дней  |  Сделок: {g['total']}
  WR: {g['winrate']}%  avgR: {g['avg_r']}  PF: {g['profit_factor']}
  Общий вывод: {analysis.get('overall_assessment', '')}
  Уверенность: {analysis.get('confidence', '?')}
  Ожид. улучшение WR: +{analysis.get('estimated_winrate_improvement', 0)}%

{'─'*60}
  КЛЮЧЕВЫЕ НАХОДКИ
{'─'*60}
{findings_text}

{'─'*60}
  ЛУЧШИЕ ПАТТЕРНЫ:  {best_pat or 'нет данных'}
  ХУДШИЕ ПАТТЕРНЫ:  {worst_pat or 'нет данных'}
  ЛУЧШИЕ ЧАСЫ UTC:  {best_h}
  ИЗБЕГАТЬ ЧАСОВ:   {avoid_h}

{'─'*60}
  ИЗМЕНЕНИЯ ПАРАМЕТРОВ
{'─'*60}
{changes_text}

{'─'*60}
{saved_line}
{'═'*60}
"""


def format_telegram(analysis: dict, stats: dict,
                    saved: bool, new_ver: int | None) -> str:
    """Краткое сообщение для Telegram."""
    g    = stats["general"]
    find = analysis.get("key_findings", [])[:3]
    par  = analysis.get("param_changes", {})

    changes = "\n".join(
        f"  {n}: {ch['old']} → <b>{ch['new']}</b>"
        for n, ch in list(par.items())[:5]
    ) if par else "  изменений нет"

    findings = "\n".join(f"  • {f}" for f in find)
    saved_icon = "✅" if saved else "⏸"

    return (
        f"🧠 <b>AI-АНАЛИТИК — НОЧНОЙ ОТЧЁТ</b>\n\n"
        f"Период: {stats['period_days']}д  |  Сделок: {g['total']}\n"
        f"WR: {g['winrate']}%  avgR: {g['avg_r']}\n\n"
        f"<b>Выводы:</b>\n{findings}\n\n"
        f"<b>Параметры:</b>\n{changes}\n\n"
        f"{saved_icon} {'Сохранено v' + str(new_ver) if saved else 'Без изменений'}\n"
        f"Уверенность: {analysis.get('confidence', '?')}"
    )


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


# ─────────────────────────────────────────────
#  ГЛАВНАЯ ФУНКЦИЯ
# ─────────────────────────────────────────────

def run_analyst(db: DB, logger: logging.Logger,
                cfg: dict = ANALYST_CFG,
                dry_run: bool = False) -> dict:
    """
    Полный цикл AI-анализа:
    1. Собрать статистику
    2. Отправить в Claude
    3. Получить параметры + объяснение
    4. Сохранить если есть улучшение
    5. Отчёт в Telegram
    """
    logger.info("=" * 55)
    logger.info("AI-АНАЛИТИК: запуск")

    # 1. Статистика
    logger.info(f"Собираю статистику за {cfg['lookback_days']} дней...")
    stats = collect_stats(db, cfg["lookback_days"])

    if stats.get("total", 0) < cfg["min_trades_required"]:
        msg = (f"Недостаточно данных: {stats.get('total', 0)} сделок "
               f"(нужно минимум {cfg['min_trades_required']})")
        logger.info(f"  {msg}")
        return {"status": "skipped", "reason": msg}

    g = stats["general"]
    logger.info(
        f"  Данные: {g['total']} сделок  WR={g['winrate']}%  "
        f"avgR={g['avg_r']}  PF={g['profit_factor']}"
    )

    # 2. Строим промпт
    logger.info("Строю промпт для Claude...")
    prompt = build_analyst_prompt(stats)
    logger.info(f"  Промпт: {len(prompt)} символов")

    # 3. Вызываем Claude
    logger.info(f"Отправляю в Claude API ({cfg['model']})...")
    try:
        analysis = call_claude(prompt, cfg)
        logger.info("  Ответ получен ✓")
    except Exception as e:
        logger.error(f"  Ошибка API: {e}")
        return {"status": "error", "error": str(e)}

    # 4. Валидируем параметры сканера + веса скорера
    raw_params = analysis.get("params", {})
    if not raw_params:
        logger.error("  Claude не вернул параметры")
        return {"status": "error", "error": "no params in response"}

    validated = validate_params(raw_params, logger)

    # Добавляем изменения весов скорера из param_changes
    changes = analysis.get("param_changes", {})
    for key, change in changes.items():
        if key.startswith("w_") and "new" in change:
            lo, hi = PARAM_BOUNDS.get(key, (1, 20))
            new_val = max(lo, min(hi, float(change["new"])))
            validated[key] = new_val
            logger.info(f"  Вес скорера {key}: {change.get('old')} → {new_val}")

    # Порог скорера
    thr_change = analysis.get("scorer_threshold_change", {})
    if thr_change and thr_change.get("new"):
        lo, hi = PARAM_BOUNDS.get("min_total_score", (40, 80))
        new_thr = max(lo, min(hi, float(thr_change["new"])))
        validated["min_total_score"] = new_thr
        logger.info(f"  Порог скорера: {thr_change.get('old')} → {new_thr}")

    analysis["params"] = validated

    logger.info("  Параметры от Claude:")
    current = stats["current_params"]
    for key, val in validated.items():
        old = current.get(key, "?")
        marker = " ←" if val != old else ""
        logger.info(f"    {key:<28} {old} → {val}{marker}")

    # 5. Решение сохранять или нет
    changes = {k: v for k, v in validated.items()
               if v != current.get(k)}

    saved      = False
    new_version = None

    if not changes:
        logger.info("  Параметры не изменились — сохранять не нужно")
    elif dry_run:
        logger.info("  [DRY RUN] Параметры не сохранены")
    else:
        # Сохраняем в params_history
        old_params = dict(current)
        new_version = db.save_params(
            params          = {**current, **validated},
            reason          = "claude_analyst",
            based_on_trades = g["total"],
            prev_stats      = {
                "winrate": g["winrate"],
                "avg_rr":  g["avg_r"],
                "total_r": g["total_r"],
            },
            expected        = {
                "winrate": g["winrate"] + analysis.get(
                    "estimated_winrate_improvement", 0),
                "avg_rr":  g["avg_r"],
            },
        )
        saved = True
        logger.info(f"  Параметры сохранены → v{new_version}")

    # 6. Отчёт
    report = format_report(analysis, stats, saved, new_version)
    print(report)

    # 7. Telegram
    tg_text = format_telegram(analysis, stats, saved, new_version)
    ok = send_telegram(
        cfg.get("telegram_token", ""),
        cfg.get("telegram_chat_id", ""),
        tg_text,
    )
    if ok:
        logger.info("  Telegram: отправлено ✓")

    logger.info("AI-АНАЛИТИК: завершён")
    logger.info("=" * 55)

    return {
        "status":       "ok",
        "analysis":     analysis,
        "stats":        stats,
        "saved":        saved,
        "new_version":  new_version,
        "changes":      changes,
    }


# ─────────────────────────────────────────────
#  КАК ПОДКЛЮЧИТЬ К MAIN.PY
# ─────────────────────────────────────────────

INTEGRATION_GUIDE = """
Чтобы claude_analyst заменил optimizer в main.py:

1. В начале main.py добавь импорт:
   from claude_analyst import run_analyst, ANALYST_CFG

2. Найди метод job_optimizer и замени его тело:

   def job_optimizer(self):
       self.logger.info("JOB: claude_analyst")
       try:
           cfg = ANALYST_CFG.copy()
           cfg["telegram_token"]   = self.cfg["telegram_token"]
           cfg["telegram_chat_id"] = self.cfg["telegram_chat_id"]

           result = run_analyst(
               db      = self.db,
               logger  = logging.getLogger("analyst"),
               cfg     = cfg,
           )

           if result.get("saved"):
               new_ver = result["new_version"]
               self.logger.info(f"Параметры обновлены → v{new_ver}")
       except Exception as e:
           self.logger.error(f"job_analyst: {e}", exc_info=True)

3. Установи переменную окружения:
   Windows PowerShell:
     $env:ANTHROPIC_API_KEY = "sk-ant-..."

   Или вставь ключ в ANALYST_CFG['api_key']
"""


# ─────────────────────────────────────────────
#  ДЕМО (без API)
# ─────────────────────────────────────────────

def run_demo():
    print("\n" + "═"*60)
    print("  ДЕМО AI-АНАЛИТИКА")
    print("  (показывает промпт и пример ответа)")
    print("═"*60)

    # Синтетическая статистика
    stats = {
        "period_days": 14,
        "total": 42,
        "general": {
            "total": 42, "wins": 23, "losses": 19,
            "winrate": 54.8, "avg_r": 0.21,
            "total_r": 8.82, "profit_factor": 1.38,
            "avg_candles": 18.3,
        },
        "patterns": [
            {"pattern":"Флаг/Вымпел","direction":"long","n":12,"wins":8,
             "winrate":66.7,"avg_r":0.58,"total_r":6.96,
             "avg_rsi":52.1,"avg_vol":1.82},
            {"pattern":"Симметричный треугольник","direction":"long","n":10,"wins":4,
             "winrate":40.0,"avg_r":-0.31,"total_r":-3.1,
             "avg_rsi":61.4,"avg_vol":1.41},
            {"pattern":"Восходящий клин (медвежий)","direction":"short","n":8,"wins":6,
             "winrate":75.0,"avg_r":0.89,"total_r":7.12,
             "avg_rsi":64.2,"avg_vol":2.11},
        ],
        "hours_utc": [
            {"hour":14,"n":8,"winrate":75.0,"avg_r":0.82},
            {"hour":10,"n":7,"winrate":71.4,"avg_r":0.64},
            {"hour":3,"n":5,"winrate":20.0,"avg_r":-0.91},
        ],
        "rsi_zones": [
            {"rsi_zone":"neutral (45-55)","n":14,"winrate":71.4,
             "avg_r":0.67,"avg_rsi":51.2},
            {"rsi_zone":"high (65-75)","n":11,"winrate":36.4,
             "avg_r":-0.42,"avg_rsi":69.8},
        ],
        "vol_zones": [
            {"vol_zone":"good (1.5-2.0x)","n":16,"winrate":68.8,"avg_r":0.61},
            {"vol_zone":"low (<1.2x)","n":9,"winrate":33.3,"avg_r":-0.54},
        ],
        "impulse_zones": [
            {"imp_zone":"strong (12-20%)","n":13,"winrate":69.2,
             "avg_r":0.72,"avg_impulse":15.8},
            {"imp_zone":"weak (<7%)","n":10,"winrate":30.0,
             "avg_r":-0.61,"avg_impulse":5.2},
        ],
        "exit_reasons": [
            {"exit_reason":"target_hit","n":23,"avg_r":1.84},
            {"exit_reason":"stop_hit","n":14,"avg_r":-0.97},
            {"exit_reason":"expired","n":5,"avg_r":-0.18},
        ],
        "equity_curve": [-1.0, -0.3, 0.8, 2.1, 1.4, 3.2, 4.1, 5.8, 7.2, 8.82],
        "current_params": {
            "resistance_period": 20, "breakout_pct": 0.002,
            "volume_multiplier": 1.3, "volume_avg_period": 20,
            "rsi_period": 14, "rsi_overbought": 72,
            "impulse_min_pct": 5.0, "compression_min_pct": 15.0,
            "consol_window_min": 15, "consol_window_max": 30,
        },
        "params_version": 1,
    }

    prompt = build_analyst_prompt(stats)
    print(f"\nПРОМПТ ({len(prompt)} символов):\n")
    print(prompt[:1500] + "\n... [сокращено для демо]\n")

    # Симуляция ответа Claude
    fake_analysis = {
        "params": {
            "resistance_period": 20, "breakout_pct": 0.002,
            "volume_multiplier": 1.5, "volume_avg_period": 20,
            "rsi_period": 14, "rsi_overbought": 68,
            "impulse_min_pct": 10.0, "compression_min_pct": 15.0,
            "consol_window_min": 15, "consol_window_max": 30,
        },
        "best_patterns":  ["Флаг/Вымпел", "Восходящий клин (медвежий)"],
        "worst_patterns": ["Симметричный треугольник"],
        "best_hours_utc": [10, 13, 14, 15],
        "avoid_hours_utc": [0, 1, 2, 3, 4],
        "key_findings": [
            "Флаг/Вымпел даёт WR=66.7% и avgR=+0.58 — лучший паттерн, оставить",
            "Симметричный треугольник убыточен (WR=40%, avgR=-0.31) — нужно отсечь",
            "RSI 45-55 при входе → WR=71.4% vs RSI 65-75 → WR=36.4% — порог оверкупленности слишком высокий",
            "Объём >1.5x даёт WR=68.8% vs <1.2x → WR=33.3% — поднять порог объёма",
            "Импульс <7% убыточен (WR=30%) — поднять минимум до 10%",
            "Часы 3:00 UTC — WR=20%, avgR=-0.91 — система торгует в плохое время",
        ],
        "param_changes": {
            "rsi_overbought": {
                "old": 72, "new": 68,
                "reason": "RSI зона 65-75 даёт WR=36.4% и avgR=-0.42. Снижение порога отсечёт перекупленные входы"
            },
            "volume_multiplier": {
                "old": 1.3, "new": 1.5,
                "reason": "Объём >1.5x даёт WR=68.8% vs 33.3% при <1.2x. Чёткая граница пролегает на 1.5x"
            },
            "impulse_min_pct": {
                "old": 5.0, "new": 10.0,
                "reason": "Импульс <7% — WR=30%, avgR=-0.61. Слабые импульсы системно убыточны"
            },
        },
        "overall_assessment": "Система прибыльна, но торгует слишком широко — нужно ужесточить фильтры",
        "confidence": "HIGH",
        "estimated_winrate_improvement": 8,
    }

    report = format_report(fake_analysis, stats, saved=False, new_version=None)
    print("ПРИМЕР ОТЧЁТА (на основе симулированного ответа Claude):")
    print(report)

    print(INTEGRATION_GUIDE)


# ─────────────────────────────────────────────
#  ТОЧКА ВХОДА
# ─────────────────────────────────────────────

if __name__ == "__main__":
    p = argparse.ArgumentParser(
        description="AI-аналитик: Claude анализирует результаты и обновляет параметры"
    )
    p.add_argument("--db",      default="trading.db")
    p.add_argument("--dry-run", action="store_true",
                   help="Анализ без сохранения параметров")
    p.add_argument("--demo",    action="store_true",
                   help="Показать промпт и пример ответа без API")
    p.add_argument("--days",    type=int,
                   default=ANALYST_CFG["lookback_days"],
                   help="Период анализа в днях")
    p.add_argument("--min",     type=int,
                   default=ANALYST_CFG["min_trades_required"],
                   help="Мин. сделок для запуска")
    args = p.parse_args()

    if args.demo:
        run_demo()
        sys.exit(0)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%H:%M:%S",
    )
    logger = logging.getLogger("claude_analyst")

    cfg = ANALYST_CFG.copy()
    cfg["lookback_days"]       = args.days
    cfg["min_trades_required"] = args.min

    db     = DB(args.db)
    result = run_analyst(db, logger, cfg, dry_run=args.dry_run)
    db.close()

    if result.get("status") == "error":
        sys.exit(1)
