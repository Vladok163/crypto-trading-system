"""
╔══════════════════════════════════════════════════════════╗
║   TELEGRAM_BOT.PY — уведомления и управление            ║
║                                                          ║
║  Функции:                                                ║
║    • Алерты о новых паттернах (из scheduled_scanner)     ║
║    • Уведомления о закрытых сделках (из tracker)         ║
║    • Утренняя сводка в 8:00 UTC                          ║
║    • Вечерний итог дня в 21:00 UTC                       ║
║    • Уведомление об обновлении параметров (optimizer)    ║
║                                                          ║
║  Команды бота:                                           ║
║    /status    — открытые сделки + P&L                    ║
║    /stats     — общая статистика (WR, R, PF)             ║
║    /today     — итог сегодняшнего дня                    ║
║    /patterns  — топ паттернов по WR                      ║
║    /params    — текущие параметры сканера                ║
║    /open      — список открытых позиций                  ║
║    /pause     — поставить систему на паузу               ║
║    /resume    — возобновить работу системы               ║
║                                                          ║
║  Настройка:                                              ║
║    1. Создай бота через @BotFather → получи TOKEN        ║
║    2. Напиши боту /start → получи CHAT_ID                ║
║    3. Вставь TOKEN и CHAT_ID в конфиг ниже               ║
╚══════════════════════════════════════════════════════════╝
"""

import sys
import json
import logging
import threading
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).parent))
from database import DB

# ─────────────────────────────────────────────
#  КОНФИГУРАЦИЯ — ЗАПОЛНИ СВОИ ДАННЫЕ
# ─────────────────────────────────────────────

BOT_CFG = {
    # ⚠️ Вставь сюда свои данные:
    "token":    "6202086733:AAGg2lfTxWDrH9Q4qIxRSzHuLtGPvWI9L0o",   # токен от @BotFather
    "chat_id":  "-1001868010697",   # твой chat_id (узнай через @userinfobot)

    # Расписание автоматических сообщений (UTC)
    "morning_hour":  8,    # утренняя сводка
    "evening_hour":  21,   # вечерний итог

    # Фильтры алертов
    "min_score_alert":     3.5,   # не слать сигналы с score ниже
    "min_ai_score_alert":  6.0,   # не слать если AI-score ниже
    "alert_near_break_pct": 30,   # слать алерт если до пробоя < 30%

    # Лимит сообщений (защита от спама)
    "max_alerts_per_hour": 10,

    # Путь к БД
    "db_path": "trading.db",
}

TELEGRAM_API = "https://api.telegram.org/bot{token}/{method}"

# Состояние системы (пауза)
_system_paused = False
_alert_count   = {"hour": None, "count": 0}  # rate limiting


# ─────────────────────────────────────────────
#  БАЗОВЫЕ ФУНКЦИИ TELEGRAM API
# ─────────────────────────────────────────────

def _api(method: str, token: str, **kwargs) -> dict:
    """Вызов Telegram Bot API."""
    url = TELEGRAM_API.format(token=token, method=method)
    try:
        r = requests.post(url, json=kwargs, timeout=10)
        return r.json()
    except Exception as e:
        return {"ok": False, "error": str(e)}


def send_message(token: str, chat_id: str, text: str,
                 parse_mode: str = "HTML",
                 disable_preview: bool = True) -> bool:
    """Отправить сообщение."""
    if not token or not chat_id:
        return False
    result = _api(
        "sendMessage", token,
        chat_id              = chat_id,
        text                 = text,
        parse_mode           = parse_mode,
        disable_web_page_preview = disable_preview,
    )
    return result.get("ok", False)


def send_photo(token: str, chat_id: str,
               photo_url: str, caption: str = "") -> bool:
    """Отправить фото (например скрин графика)."""
    if not token or not chat_id:
        return False
    result = _api(
        "sendPhoto", token,
        chat_id   = chat_id,
        photo     = photo_url,
        caption   = caption,
        parse_mode = "HTML",
    )
    return result.get("ok", False)


def get_updates(token: str, offset: int = 0) -> list[dict]:
    """Получить новые сообщения (long polling)."""
    result = _api(
        "getUpdates", token,
        offset  = offset,
        timeout = 30,
    )
    if result.get("ok"):
        return result.get("result", [])
    return []


def answer_callback(token: str, callback_id: str, text: str = ""):
    """Ответить на нажатие inline-кнопки."""
    _api("answerCallbackQuery", token,
         callback_query_id=callback_id, text=text)


# ─────────────────────────────────────────────
#  RATE LIMITER
# ─────────────────────────────────────────────

def _check_rate_limit(cfg: dict) -> bool:
    """True если можно слать, False если превышен лимит."""
    global _alert_count
    now_hour = datetime.now(timezone.utc).hour
    if _alert_count["hour"] != now_hour:
        _alert_count = {"hour": now_hour, "count": 0}
    if _alert_count["count"] >= cfg["max_alerts_per_hour"]:
        return False
    _alert_count["count"] += 1
    return True


# ─────────────────────────────────────────────
#  ФОРМАТИРОВАНИЕ СООБЩЕНИЙ
# ─────────────────────────────────────────────

def fmt_signal_alert(signal: dict) -> str:
    """Алерт о новом паттерне от сканера."""
    dir_icon  = "🟢" if signal["direction"] == "bull" else "🔴"
    dir_text  = "LONG ↑" if signal["direction"] == "bull" else "SHORT ↓"
    fire      = " 🔥" if signal.get("near_break_pct", 100) < 20 else ""
    score     = signal.get("score", 0)
    ai_score  = signal.get("ai_filter_score")
    stars     = "★" * round(score) + "☆" * (5 - round(score))
    ai_line   = f"\nAI score:   <b>{ai_score:.1f}/10</b>" if ai_score else ""

    return (
        f"{dir_icon} <b>НОВЫЙ СИГНАЛ{fire}</b>\n\n"
        f"<b>{signal['symbol']}</b> [{signal.get('timeframe','?')}]  "
        f"<b>{dir_text}</b>\n"
        f"Паттерн:    {signal.get('pattern','?')}\n"
        f"Цена:       <code>{signal.get('price','?')}</code>\n"
        f"Импульс:    {signal.get('impulse_pct','?')}%  "
        f"Сжатие: {signal.get('compression_pct','?')}%\n"
        f"RSI:        {signal.get('rsi','?')}  "
        f"Объём: {signal.get('volume_ratio','?')}x\n"
        f"До пробоя:  {signal.get('near_break_pct','?')}%"
        f"{ai_line}\n"
        f"Уровни:     R <code>{signal.get('resistance','?')}</code>  "
        f"S <code>{signal.get('support','?')}</code>\n"
        f"Цель/Стоп:  <code>{signal.get('target','?')}</code> / "
        f"<code>{signal.get('stop_level','?')}</code>\n"
        f"Score:      {stars} ({score})"
    )


def fmt_trade_closed(trade: dict, exit_price: float,
                     exit_reason: str, pnl_pct: float,
                     pnl_r: float, candles: int) -> str:
    """Уведомление о закрытой сделке."""
    reason_map = {
        "target_hit": ("🎯", "ЦЕЛЬ"),
        "stop_hit":   ("🛑", "СТОП"),
        "trailing":   ("📍", "ТРЕЙЛИНГ"),
        "expired":    ("⏰", "ТАЙМАУТ"),
    }
    icon, label = reason_map.get(exit_reason, ("📌", exit_reason.upper()))
    color = "🟢" if pnl_pct >= 0 else "🔴"
    sign  = "+" if pnl_pct >= 0 else ""
    dir_t = "LONG" if trade.get("direction") == "long" else "SHORT"

    return (
        f"{icon} <b>{label}</b>  {color}\n\n"
        f"<b>{trade['symbol']}</b> [{trade.get('timeframe','?')}]  {dir_t}\n"
        f"Вход:    <code>{trade['entry_price']}</code>\n"
        f"Выход:   <code>{exit_price}</code>\n"
        f"P&L:     <b>{sign}{pnl_pct:.2f}%</b>  ({sign}{pnl_r:.2f}R)\n"
        f"Свечей:  {candles}\n"
        f"{'📋 paper' if trade.get('is_paper') else '💰 LIVE'}"
    )


def fmt_morning_brief(db: DB) -> str:
    """Утренняя сводка — открытые позиции + статистика за неделю."""
    open_trades = db.get_open_trades()
    stats_7d    = _get_stats_days(db, 7)
    stats_all   = db.get_stats()
    params      = db.get_active_params()

    now_utc = datetime.now(timezone.utc).strftime("%d.%m.%Y")

    # Открытые позиции
    if open_trades:
        pos_lines = []
        for t in open_trades[:5]:  # макс 5
            dir_i = "↑" if t["direction"] == "long" else "↓"
            pos_lines.append(
                f"  {dir_i} {t['symbol']} @ {t['entry_price']}"
                f"  TP={t['take_profit']}  SL={t['stop_loss']}"
            )
        pos_text = "\n".join(pos_lines)
        if len(open_trades) > 5:
            pos_text += f"\n  ... и ещё {len(open_trades)-5}"
    else:
        pos_text = "  Открытых позиций нет"

    # Статистика 7 дней
    w7 = stats_7d
    wa = stats_all

    return (
        f"☀️ <b>ДОБРОЕ УТРО — {now_utc}</b>\n\n"
        f"<b>Открытые позиции ({len(open_trades)}):</b>\n"
        f"{pos_text}\n\n"
        f"<b>Статистика за 7 дней:</b>\n"
        f"Сделок:  {w7.get('total',0)}  "
        f"WR: <b>{w7.get('winrate_%',0)}%</b>\n"
        f"Avg R:   {w7.get('avg_r',0)}  "
        f"Total R: <b>{w7.get('total_r',0)}</b>\n"
        f"PF:      {w7.get('profit_factor',0)}\n\n"
        f"<b>Всего за всё время:</b>\n"
        f"Сделок: {wa.get('total',0)}  "
        f"WR: {wa.get('winrate_%',0)}%  "
        f"Total R: {wa.get('total_r',0)}\n\n"
        f"⚙️ Параметры v{db._active_params_version()}: "
        f"RSI≤{params.get('rsi_overbought','?')}  "
        f"Vol≥{params.get('volume_multiplier','?')}x  "
        f"Imp≥{params.get('impulse_min_pct','?')}%"
    )


def fmt_evening_summary(db: DB) -> str:
    """Вечерний итог дня."""
    today   = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    stats_d = _get_stats_days(db, 1)

    # Сделки за сегодня
    rows = db.conn.execute("""
        SELECT r.symbol, r.direction, r.outcome,
               r.pnl_r, r.pnl_pct, t.exit_reason, r.pattern
        FROM results r LEFT JOIN trades t ON r.trade_id=t.id
        WHERE date(r.exit_time) = ?
        ORDER BY r.exit_time DESC
        LIMIT 10
    """, (today,)).fetchall()

    trades_lines = []
    for row in rows:
        row  = dict(row)
        icon = "✅" if row["outcome"] == "win" else "❌"
        r_s  = f"{row['pnl_r']:+.2f}R"
        trades_lines.append(
            f"  {icon} {row['symbol']} "
            f"{'↑' if row['direction']=='long' else '↓'}  "
            f"{r_s}  {row.get('exit_reason','?')}"
        )

    trades_text = ("\n".join(trades_lines)
                   if trades_lines else "  Сделок за сегодня нет")

    sd = stats_d
    wr  = sd.get("winrate_%", 0)
    ar  = sd.get("avg_r", 0)
    tr  = sd.get("total_r", 0)
    pf  = sd.get("profit_factor", 0)
    tot = sd.get("total", 0)

    emoji = "🎉" if tr > 0 else ("😐" if tr == 0 else "😔")

    # Лучший паттерн за 7 дней
    pat_stats = db.get_pattern_stats()
    best_pat  = pat_stats[0] if pat_stats else None
    best_line = (
        f"\n🏆 Лучший паттерн: {best_pat['pattern']} "
        f"(WR={best_pat['winrate_%']}%  avgR={best_pat['avg_r']})"
        if best_pat else ""
    )

    return (
        f"{emoji} <b>ИТОГ ДНЯ</b>\n\n"
        f"<b>Сделки сегодня ({tot}):</b>\n"
        f"{trades_text}\n\n"
        f"<b>Результат дня:</b>\n"
        f"Winrate:  <b>{wr}%</b>  ({sd.get('wins',0)}W / {sd.get('losses',0)}L)\n"
        f"Total R:  <b>{tr:+.3f}R</b>\n"
        f"Avg R:    {ar}\n"
        f"PF:       {pf}"
        f"{best_line}"
    )


def fmt_params_updated(old_params: dict, new_params: dict,
                       version: int, metrics: dict) -> str:
    """Уведомление об обновлении параметров оптимизатором."""
    changes = []
    for k in new_params:
        ov = old_params.get(k)
        nv = new_params.get(k)
        if ov != nv:
            changes.append(f"  {k}: {ov} → <b>{nv}</b>")

    changes_text = "\n".join(changes) if changes else "  Изменений нет"
    wr   = metrics.get("winrate_%", "?")
    avgr = metrics.get("avg_r", "?")
    tr   = metrics.get("total_r", "?")

    return (
        f"⚙️ <b>ПАРАМЕТРЫ ОБНОВЛЕНЫ — v{version}</b>\n\n"
        f"<b>Изменения:</b>\n{changes_text}\n\n"
        f"<b>Метрики которые привели к обновлению:</b>\n"
        f"WR: {wr}%  avgR: {avgr}  totalR: {tr}\n\n"
        f"Оптимизатор работает на основе накопленных сделок 📊"
    )


def fmt_status(db: DB) -> str:
    """Ответ на команду /status — полная информация."""
    open_trades = db.get_open_trades()
    stats_all   = db.get_stats()
    stats_20    = db.get_stats(last_n=20)

    # BTC режим
    btc_line = ""
    try:
        from signal_scorer import _get_klines, _btc_regime
        df_btc = _get_klines("BTCUSDT", "15m", 100)
        if df_btc is not None:
            regime, _ = _btc_regime(df_btc)
            btc_line = f"BTC: <code>{regime}</code>"
    except Exception:
        pass

    # Текущие цены для P&L
    prices = {}
    try:
        import requests as _req
        r = _req.get("https://api.bybit.com/v5/market/tickers",
            params={"category": "linear"}, timeout=5)
        if r.status_code == 200:
            for t in r.json()["result"]["list"]:
                prices[t["symbol"]] = float(t["lastPrice"])
    except Exception:
        pass

    # Открытые позиции с P&L
    if not open_trades:
        pos_text = "  Открытых позиций нет 📭"
    else:
        lines = []
        for t in open_trades:
            d     = "↑" if t["direction"] == "long" else "↓"
            sign  = 1 if t["direction"] == "long" else -1
            price = prices.get(t["symbol"], 0)
            if price and t["entry_price"]:
                pnl   = (price - t["entry_price"]) / t["entry_price"] * sign * 100
                pnl_s = f"<b>{pnl:+.2f}%</b>"
            else:
                pnl_s = "н/д"
            lines.append(
                f"{d} <b>{t['symbol']}</b> [{t.get('timeframe','?')}]  {pnl_s}\n"
                f"   {t['entry_price']:.5g} → TP {t['take_profit']:.5g}  SL {t['stop_loss']:.5g}"
            )
        pos_text = "\n".join(lines)

    all_n   = stats_all.get("total", 0)
    all_wr  = stats_all.get("winrate_%", 0)
    all_r   = stats_all.get("total_r", 0)
    all_avg = stats_all.get("avg_r", 0)
    all_pf  = stats_all.get("profit_factor", 0)
    rec_wr  = stats_20.get("winrate_%", 0)
    rec_avg = stats_20.get("avg_r", 0)

    icon = "⏸" if _system_paused else "🟢"
    return (
        f"📊 <b>СТАТУС</b>  {datetime.now(timezone.utc).strftime('%d.%m %H:%M UTC')}\n"
        f"{icon} {'ПАУЗА' if _system_paused else 'АКТИВНА'}  {btc_line}\n\n"
        f"<b>Открытые ({len(open_trades)}):</b>\n{pos_text}\n\n"
        f"<b>Всего сделок: {all_n}</b>\n"
        f"WR <b>{all_wr}%</b>  avgR <b>{all_avg}</b>  PF {all_pf}\n"
        f"Total R: <b>{all_r}</b>\n\n"
        f"Последние 20: WR={rec_wr}%  avgR={rec_avg}"
    )


def fmt_stats(db: DB) -> str:
    """Ответ на команду /stats."""
    all_s   = db.get_stats()
    rec_s   = db.get_stats(last_n=20)
    pat     = db.get_pattern_stats()

    pat_lines = []
    for p in pat[:5]:
        bar  = "█" * int(p["winrate_%"] / 14)
        pat_lines.append(
            f"  {bar:<5} {p['pattern'][:28]}\n"
            f"       WR={p['winrate_%']}%  avgR={p['avg_r']}  n={p['total']}"
        )
    pat_text = "\n".join(pat_lines) if pat_lines else "  Нет данных"

    return (
        f"📈 <b>СТАТИСТИКА</b>\n\n"
        f"<b>Все сделки ({all_s.get('total',0)}):</b>\n"
        f"WR:    <b>{all_s.get('winrate_%',0)}%</b>\n"
        f"Avg R: <b>{all_s.get('avg_r',0)}</b>\n"
        f"PF:    {all_s.get('profit_factor',0)}\n"
        f"Total R: <b>{all_s.get('total_r',0)}</b>\n"
        f"Best: {all_s.get('best_trade_r','?')}R  "
        f"Worst: {all_s.get('worst_trade_r','?')}R\n\n"
        f"<b>Последние 20:</b>\n"
        f"WR: {rec_s.get('winrate_%',0)}%  "
        f"avgR: {rec_s.get('avg_r',0)}\n\n"
        f"<b>Топ паттернов:</b>\n{pat_text}"
    )


def fmt_params(db: DB) -> str:
    """Ответ на команду /params."""
    params  = db.get_active_params()
    ver     = db._active_params_version()
    history = db.get_params_history()

    lines = [f"  {k}: <code>{v}</code>" for k, v in params.items()]
    params_text = "\n".join(lines)

    hist_lines = []
    for h in history[:4]:
        active = " ← текущая" if h["is_active"] else ""
        hist_lines.append(
            f"  v{h['version']} [{h['changed_at'][:10]}]"
            f" {h['changed_reason']}{active}"
        )
    hist_text = "\n".join(hist_lines)

    return (
        f"⚙️ <b>ПАРАМЕТРЫ СКАНЕРА v{ver}</b>\n\n"
        f"{params_text}\n\n"
        f"<b>История версий:</b>\n{hist_text}"
    )


# ─────────────────────────────────────────────
#  ВСПОМОГАТЕЛЬНЫЕ
# ─────────────────────────────────────────────

def _get_stats_days(db: DB, days: int) -> dict:
    """Статистика за последние N дней."""
    cutoff = (datetime.now(timezone.utc) - timedelta(days=days)
              ).strftime("%Y-%m-%d %H:%M:%S")
    rows = db.conn.execute("""
        SELECT outcome, pnl_r, pnl_pct
        FROM results WHERE exit_time > ?
    """, (cutoff,)).fetchall()

    if not rows:
        return {"total": 0, "wins": 0, "losses": 0,
                "winrate_%": 0, "avg_r": 0,
                "total_r": 0, "profit_factor": 0}

    total  = len(rows)
    wins   = sum(1 for r in rows if r["outcome"] == "win")
    losses = sum(1 for r in rows if r["outcome"] == "loss")
    rs     = [r["pnl_r"] for r in rows if r["pnl_r"] is not None]
    win_r  = sum(r for r in rs if r > 0)
    loss_r = abs(sum(r for r in rs if r < 0))
    pf     = round(win_r / loss_r, 2) if loss_r > 0 else (
        10.0 if win_r > 0 else 0
    )

    return {
        "total":         total,
        "wins":          wins,
        "losses":        losses,
        "winrate_%":     round(wins / total * 100, 1) if total else 0,
        "avg_r":         round(sum(rs) / len(rs), 3) if rs else 0,
        "total_r":       round(sum(rs), 3),
        "profit_factor": pf,
    }


def _is_paused() -> bool:
    return _system_paused


# ─────────────────────────────────────────────
#  ОБРАБОТЧИК КОМАНД
# ─────────────────────────────────────────────

def handle_command(text: str, db: DB, cfg: dict) -> str | None:
    """
    Обрабатывает команду от пользователя.
    Возвращает текст ответа или None.
    """
    global _system_paused
    cmd = text.strip().lower().split()[0]

    if cmd == "/start":
        return (
            "🤖 <b>Trading Bot активен</b>\n\n"
            "Доступные команды:\n"
            "/status  — открытые позиции\n"
            "/stats   — статистика\n"
            "/today   — итог сегодня\n"
            "/patterns — топ паттернов\n"
            "/params  — параметры сканера\n"
            "/open    — открытые сделки\n"
            "/pause   — пауза системы\n"
            "/resume  — возобновить"
        )
    elif cmd == "/status":
        return fmt_status(db)
    elif cmd == "/stats":
        return fmt_stats(db)
    elif cmd == "/today":
        return fmt_evening_summary(db)
    elif cmd == "/patterns":
        pat    = db.get_pattern_stats()
        lines  = []
        for p in pat:
            bar = "█" * int(p["winrate_%"] / 12)
            lines.append(
                f"{bar} <b>{p['pattern']}</b>\n"
                f"WR={p['winrate_%']}%  "
                f"avgR={p['avg_r']}  "
                f"n={p['total']}"
            )
        body = "\n\n".join(lines) if lines else "Данных пока нет"
        return f"📊 <b>ПАТТЕРНЫ ПО WR</b>\n\n{body}"
    elif cmd == "/params":
        return fmt_params(db)
    elif cmd == "/open":
        return fmt_status(db)
    elif cmd == "/pause":
        _system_paused = True
        return "⏸ <b>Система поставлена на паузу.</b>\nНовые сделки открываться не будут."
    elif cmd == "/resume":
        _system_paused = False
        return "▶️ <b>Система возобновлена.</b>"
    elif cmd == "/score":
        rows = db.conn.execute("""
            SELECT symbol, timeframe, direction, pattern,
                   ai_filter_score, status, signal_time
            FROM signals
            WHERE status IN ('traded','filtered','rejected')
            ORDER BY signal_time DESC LIMIT 10
        """).fetchall()
        if not rows:
            return "Сигналов пока нет"
        lines = ["📋 <b>ПОСЛЕДНИЕ СИГНАЛЫ</b>\n"]
        for r in rows:
            r = dict(r)
            icon  = {"traded": "✅", "filtered": "🔵", "rejected": "❌"}.get(r["status"], "?")
            score = r["ai_filter_score"] or 0
            d     = "↑" if r["direction"] == "bull" else "↓"
            lines.append(
                f"{icon} <b>{r['symbol']}</b> {r['timeframe']} {d} "
                f"score=<code>{score:.1f}</code>\n"
                f"   {r['pattern'][:30]}"
            )
        return "\n".join(lines)

    elif cmd == "/risk":
        open_trades = db.get_open_trades()
        longs  = [t for t in open_trades if t["direction"] == "long"]
        shorts = [t for t in open_trades if t["direction"] == "short"]
        try:
            from signal_scorer import _get_klines, _btc_regime
            df_btc = _get_klines("BTCUSDT", "15m", 100)
            regime = "unknown"
            if df_btc is not None:
                regime, _ = _btc_regime(df_btc)
        except Exception:
            regime = "unknown"
        longs_txt  = "\n".join(f"  ↑ {t['symbol']}" for t in longs)  or "  —"
        shorts_txt = "\n".join(f"  ↓ {t['symbol']}" for t in shorts) or "  —"
        return (
            f"⚡ <b>EXPOSURE</b>\n\n"
            f"BTC режим: <code>{regime}</code>\n"
            f"Лонгов:  <b>{len(longs)}</b>\n"
            f"Шортов:  <b>{len(shorts)}</b>\n"
            f"Всего:   <b>{len(open_trades)}</b>\n\n"
            f"В лонге:\n{longs_txt}\n\n"
            f"В шорте:\n{shorts_txt}"
        )

    elif cmd == "/ping":
        return f"🏓 Pong!  {datetime.now(timezone.utc).strftime('%H:%M UTC')}"
    else:
        return (f"❓ Неизвестная команда: <code>{cmd}</code>\n"
                f"Напиши /start чтобы увидеть список команд")


# ─────────────────────────────────────────────
#  ПУБЛИЧНЫЕ ФУНКЦИИ ДЛЯ ДРУГИХ МОДУЛЕЙ
# ─────────────────────────────────────────────

class TelegramNotifier:
    """
    Используй этот класс из других модулей системы.

    Пример в scheduled_scanner.py:
        notifier = TelegramNotifier(cfg["telegram_token"], cfg["chat_id"])
        notifier.signal(signal_dict)

    Пример в tracker.py:
        notifier.trade_closed(trade, exit_price, reason, pnl_pct, pnl_r, candles)
    """

    def __init__(self, token: str, chat_id: str, cfg: dict = BOT_CFG):
        self.token   = token
        self.chat_id = chat_id
        self.cfg     = cfg

    def _send(self, text: str) -> bool:
        return send_message(self.token, self.chat_id, text)

    def signal(self, signal: dict) -> bool:
        """Алерт о новом сигнале. Отправляет только если score высокий."""
        if signal.get("score", 0) < self.cfg["min_score_alert"]:
            return False
        ai  = signal.get("ai_filter_score")
        if ai and ai < self.cfg["min_ai_score_alert"]:
            return False
        if not _check_rate_limit(self.cfg):
            return False
        return self._send(fmt_signal_alert(signal))

    def trade_closed(self, trade: dict, exit_price: float,
                     exit_reason: str, pnl_pct: float,
                     pnl_r: float, candles: int) -> bool:
        """Уведомление о закрытии сделки."""
        text = fmt_trade_closed(
            trade, exit_price, exit_reason, pnl_pct, pnl_r, candles
        )
        return self._send(text)

    def params_updated(self, old_p: dict, new_p: dict,
                       version: int, metrics: dict) -> bool:
        """Уведомление об обновлении параметров оптимизатором."""
        return self._send(fmt_params_updated(old_p, new_p, version, metrics))

    def morning_brief(self, db: DB) -> bool:
        return self._send(fmt_morning_brief(db))

    def evening_summary(self, db: DB) -> bool:
        return self._send(fmt_evening_summary(db))

    def custom(self, text: str) -> bool:
        return self._send(text)


# ─────────────────────────────────────────────
#  POLLING LOOP (слушаем команды пользователя)
# ─────────────────────────────────────────────

def run_polling(cfg: dict, db: DB, logger: logging.Logger):
    """
    Запускает long polling — слушает команды от пользователя.
    Работает в отдельном потоке.
    """
    token   = cfg["token"]
    chat_id = cfg["chat_id"]
    offset  = 0

    logger.info("Telegram polling запущен. Жду команды...")

    while True:
        try:
            updates = get_updates(token, offset)
            for upd in updates:
                offset = upd["update_id"] + 1
                msg    = upd.get("message", {})
                text   = msg.get("text", "")
                from_id = str(msg.get("chat", {}).get("id", ""))

                # Принимаем только от авторизованного chat_id
                #if from_id != str(chat_id):
                    #continue

                if text.startswith("/"):
                    logger.info(f"Команда: {text}")
                    reply = handle_command(text, db, cfg)
                    if reply:
                        send_message(token, chat_id, reply)

        except Exception as e:
            logger.warning(f"Polling error: {e}")
            time.sleep(5)

        time.sleep(1)


def start_polling_thread(cfg: dict, db: DB,
                          logger: logging.Logger) -> threading.Thread:
    """Запускает polling в фоновом потоке."""
    t = threading.Thread(
        target=run_polling,
        args=(cfg, db, logger),
        daemon=True,
        name="telegram-polling",
    )
    t.start()
    return t


# ─────────────────────────────────────────────
#  АВТОМАТИЧЕСКИЕ СВОДКИ (для планировщика)
# ─────────────────────────────────────────────

def send_morning_brief(cfg: dict, db: DB, logger: logging.Logger):
    """Вызывается планировщиком в 8:00 UTC."""
    logger.info("Отправляю утреннюю сводку в Telegram...")
    text = fmt_morning_brief(db)
    ok   = send_message(cfg["token"], cfg["chat_id"], text)
    logger.info(f"Утренняя сводка: {'OK' if ok else 'FAIL'}")


def send_evening_summary(cfg: dict, db: DB, logger: logging.Logger):
    """Вызывается планировщиком в 21:00 UTC."""
    logger.info("Отправляю вечерний итог в Telegram...")
    db.update_daily_stats()
    text = fmt_evening_summary(db)
    ok   = send_message(cfg["token"], cfg["chat_id"], text)
    logger.info(f"Вечерний итог: {'OK' if ok else 'FAIL'}")


# ─────────────────────────────────────────────
#  ТОЧКА ВХОДА
# ─────────────────────────────────────────────

if __name__ == "__main__":
    import argparse, tempfile, os

    p = argparse.ArgumentParser(description="Telegram бот торговой системы")
    p.add_argument("--db",      default=BOT_CFG["db_path"])
    p.add_argument("--token",   default=BOT_CFG["token"],
                   help="Telegram bot token")
    p.add_argument("--chat-id", default=BOT_CFG["chat_id"],
                   help="Telegram chat ID")
    p.add_argument("--test",    action="store_true",
                   help="Отправить тестовые сообщения и выйти")
    p.add_argument("--demo",    action="store_true",
                   help="Показать как выглядят сообщения (без отправки)")
    args = p.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%H:%M:%S",
    )
    logger = logging.getLogger("telegram_bot")

    cfg = BOT_CFG.copy()
    cfg["token"]   = args.token or BOT_CFG["token"]
    cfg["chat_id"] = args.chat_id or BOT_CFG["chat_id"]

    # ── ДЕМО — покажи как выглядят сообщения ────────────
    if args.demo:
        tmp = tempfile.mktemp(suffix=".db")
        try:
            db = DB(tmp)

            # Добавляем немного данных
            s1 = db.add_signal("BTCUSDT","5m","Флаг/Вымпел","bull",79500,
                               resistance=80000, support=79000,
                               target=82000, stop_level=78500,
                               rsi=52.3, volume_ratio=1.7, score=3.8,
                               impulse_pct=14.5, compression_pct=52.0,
                               vol_declining=True, ai_filter_score=7.2)
            t1 = db.open_trade(s1,"BTCUSDT","5m","long",
                               79600, 78500, 82000, is_paper=True)
            s2 = db.add_signal("SOLUSDT","15m","Восходящий клин (медвежий)","bear",
                               148.5, resistance=150, support=146,
                               target=138, stop_level=152,
                               rsi=66.0, volume_ratio=2.1, score=4.2,
                               impulse_pct=19.3, compression_pct=61.0,
                               vol_declining=True, ai_filter_score=8.1)

            # Закрываем сделку
            db.close_trade(t1, 82000, "target_hit", candles_held=32)

            sep = "─" * 55

            print(f"\n{sep}")
            print("  АЛЕРТ О НОВОМ СИГНАЛЕ:")
            print(sep)
            sig_dict = {
                "symbol":"BTCUSDT","timeframe":"5m","direction":"bull",
                "pattern":"Флаг/Вымпел","price":79500,
                "impulse_pct":14.5,"compression_pct":52.0,
                "rsi":52.3,"volume_ratio":1.7,"score":3.8,
                "resistance":80000,"support":79000,
                "target":82000,"stop_level":78500,
                "near_break_pct":12.3,"ai_filter_score":7.2,
            }
            print(fmt_signal_alert(sig_dict))

            print(f"\n{sep}")
            print("  ЗАКРЫТИЕ СДЕЛКИ (цель):")
            print(sep)
            trade_dict = {"symbol":"BTCUSDT","timeframe":"5m",
                         "direction":"long","entry_price":79600,"is_paper":True}
            print(fmt_trade_closed(trade_dict, 82000, "target_hit",
                                   3.01, 1.94, 32))

            print(f"\n{sep}")
            print("  ЗАКРЫТИЕ СДЕЛКИ (стоп):")
            print(sep)
            print(fmt_trade_closed(trade_dict, 78500, "stop_hit",
                                   -1.38, -0.89, 8))

            print(f"\n{sep}")
            print("  УТРЕННЯЯ СВОДКА:")
            print(sep)
            print(fmt_morning_brief(db))

            print(f"\n{sep}")
            print("  ВЕЧЕРНИЙ ИТОГ:")
            print(sep)
            print(fmt_evening_summary(db))

            print(f"\n{sep}")
            print("  ОБНОВЛЕНИЕ ПАРАМЕТРОВ:")
            print(sep)
            old_p = {"rsi_overbought":72,"volume_multiplier":1.3,"impulse_min_pct":5.0}
            new_p = {"rsi_overbought":68,"volume_multiplier":1.5,"impulse_min_pct":5.0}
            print(fmt_params_updated(old_p, new_p, 2,
                                     {"winrate_%":68.5,"avg_r":1.21,"total_r":45.3}))

            print(f"\n{sep}")
            print("  /STATUS КОМАНДА:")
            print(sep)
            print(fmt_status(db))

            print(f"\n{sep}")
            print("  /STATS КОМАНДА:")
            print(sep)
            print(fmt_stats(db))

            print(f"\n{sep}")
            print("  /PARAMS КОМАНДА:")
            print(sep)
            print(fmt_params(db))

            db.close()

        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)

        print(f"\n{'═'*55}")
        print("  Демо завершено.")
        print("  Чтобы включить бота — добавь token и chat_id в BOT_CFG")
        print(f"{'═'*55}\n")

    # ── ТЕСТ — реальная отправка ─────────────────────────
    elif args.test:
        if not cfg["token"] or not cfg["chat_id"]:
            print("❌ Укажи --token и --chat-id для теста")
            sys.exit(1)
        db = DB(cfg["db_path"])
        ok = send_message(
            cfg["token"], cfg["chat_id"],
            "🤖 <b>Trading Bot запущен!</b>\n\n"
            f"Время: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}\n"
            "Система готова к работе ✅"
        )
        print(f"Тестовое сообщение: {'✅ OK' if ok else '❌ FAIL'}")
        db.close()

    # ── ДЕМОН — polling + автосводки ────────────────────
    else:
        if not cfg["token"] or not cfg["chat_id"]:
            print("❌ Заполни token и chat_id в BOT_CFG (или передай через аргументы)")
            print("   --token  YOUR_BOT_TOKEN")
            print("   --chat-id YOUR_CHAT_ID")
            sys.exit(1)

        db = DB(cfg["db_path"])

        # Запускаем polling в фоне
        polling_thread = start_polling_thread(cfg, db, logger)

        # Планировщик для автосводок
        from apscheduler.schedulers.blocking import BlockingScheduler
        scheduler = BlockingScheduler(timezone="UTC")
        scheduler.add_job(
            send_morning_brief, "cron",
            hour=cfg["morning_hour"], minute=0,
            args=[cfg, db, logger], id="morning",
        )
        scheduler.add_job(
            send_evening_summary, "cron",
            hour=cfg["evening_hour"], minute=0,
            args=[cfg, db, logger], id="evening",
        )

        logger.info(f"Утренняя сводка: {cfg['morning_hour']}:00 UTC")
        logger.info(f"Вечерний итог:   {cfg['evening_hour']}:00 UTC")
        logger.info("Бот запущен. Ctrl+C для выхода.")

        send_message(
            cfg["token"], cfg["chat_id"],
            f"🤖 <b>Бот перезапущен</b>\n"
            f"{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}"
        )

        try:
            scheduler.start()
        except KeyboardInterrupt:
            logger.info("Бот остановлен.")
            db.close()
