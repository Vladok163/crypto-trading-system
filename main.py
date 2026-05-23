"""
╔══════════════════════════════════════════════════════════╗
║   MAIN.PY — точка входа торговой системы                 ║
║                                                          ║
║  Запускает и координирует все модули:                    ║
║                                                          ║
║   Каждые 15 мин  → scheduled_scanner  (сканер)          ║
║   Каждые 15 мин  → ai_filter          (фильтр)          ║
║   Каждые  5 мин  → tracker            (трекер сделок)   ║
║   Каждый день    → optimizer          (оптимизатор)     ║
║   В 08:00 UTC    → telegram morning   (утренняя сводка) ║
║   В 21:00 UTC    → telegram evening   (вечерний итог)   ║
║                                                          ║
║  Запуск:                                                 ║
║    python main.py                  # полная система      ║
║    python main.py --paper-only     # только paper trade  ║
║    python main.py --scan-only      # только сканер       ║
║    python main.py --status         # статус и выход      ║
║    python main.py --once           # один прогон всего   ║
╚══════════════════════════════════════════════════════════╝
"""

import argparse
import logging
import os
import signal
import sys
import time
os.environ.setdefault(
    "ANTHROPIC_API_KEY",
    "YOUR_ANTHROPIC_API_KEY"
)
from datetime import datetime, timezone, timedelta
from pathlib import Path

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.events import (
    EVENT_JOB_ERROR, EVENT_JOB_EXECUTED, EVENT_JOB_MISSED,
)

sys.path.insert(0, str(Path(__file__).parent))

from database          import DB
try:
    from bybit_order import BybitOrderClient, calc_position_size as calc_live_size
    BYBIT_AVAILABLE = True
except ImportError:
    BYBIT_AVAILABLE = False

# ─────────────────────────────────────────────
#  LIVE CONFIG — параметры реальной торговли
# ─────────────────────────────────────────────
LIVE_CFG = {
    "enabled":         True,    # True = включить live параллельно с paper
    "deposit":         100,      # реальный депозит $
    "leverage":        3,        # плечо x3
    "risk_pct":        1.0,      # 1% от депозита = $1 на сделку

    # Фильтры сигналов (независимо от paper)
    "min_ai_score":    5.5,      # минимальный AI score для live
    "min_rr":          2.0,      # минимальный RR
    "only_patterns":   [],       # [] = все паттерны
    "only_direction":  [],       # [] = оба направления

    # Лимиты (независимо от paper лимитов)
    "max_open_trades": 5,        # макс одновременных live сделок (paper=60)

    # Трейлинг стоп Bybit
    "trailing_pct":     1.5,     # % трейлинга от цены
    "trailing_act_pct": 1.5,     # активация при +1.5% от входа
    "max_longs":       3,        # макс лонгов
    "max_shorts":      5,        # макс шортов

    # BTC режим для live (независимо от paper)
    "max_by_regime": {
        "trend_up":   5,
        "trend_down": 4,
        "chop":       5,         # при боковике меньше live сделок
        "volatile":   5,
        "normal":     4,
        "unknown":    5,
    },
}
from scheduled_scanner import run_scan, get_top_symbols, CONFIG as SCAN_CFG
from ai_filter         import run_filter, FILTER_CFG
from tracker           import run_tracker, TrailingStopManager, TRACKER_CFG
from optimizer         import run_optimizer, OPT_CFG, print_report
from telegram_bot      import (
    TelegramNotifier, BOT_CFG,
    send_morning_brief, send_evening_summary,
    start_polling_thread, fmt_signal_alert,
)

# ─────────────────────────────────────────────
#  МАСТЕР-КОНФИГ СИСТЕМЫ
# ─────────────────────────────────────────────

SYSTEM_CFG = {
    # ── База данных ──────────────────────────
    "db_path":   "trading.db",

    # ── Расписание (минуты) ──────────────────
    "scan_interval":       5,   # сканер паттернов
    "filter_interval":     5,   # AI-фильтр (сразу после сканера)
    "tracker_interval":    5,   # трекер открытых сделок
    "optimizer_hour":      3,   # час UTC для запуска оптимизатора
    "morning_brief_hour":  8,   # утренняя сводка Telegram
    "evening_brief_hour": 21,   # вечерний итог Telegram

    # ── Сканер ───────────────────────────────
    "top_symbols":        400,
    "timeframes":       ["15m", "1h"],
    "min_score_save":    2.5,

    # ── Торговля ─────────────────────────────
    "paper_only":        True,   # True = только бумажная торговля

    # ── Live торговля (paper_only=False) ─────────────────────
    "live_deposit":      100,    # реальный депозит $
    "live_leverage":       3,    # плечо x3
    "live_risk_pct":      3.0,   # риск 1% на сделку = $1
    "bybit_api_key":    "HiQZ5El0BFkLemeZsN",      # или env BYBIT_API_KEY
    "bybit_api_secret": "YOUR_BYBIT_API_SECRET",      # или env BYBIT_API_SECRET
    "auto_open_trades":  True,   # автоматически открывать сделки по сигналам
    "max_open_trades":   60,      # максимум одновременных открытых сделок
    "risk_per_trade_pct": 0.3,   # % депозита на сделку (для расчёта размера)
    "deposit_usdt":    145_000,  # твой депозит

    # ── Фильтр перед открытием сделки ────────
    "min_ai_score_trade": 3.5,   # минимальный AI-score для открытия сделки

    # ── Exposure engine ──────────────────────────────────
    "max_long_exposure_pct":   15.0,  # макс % депозита в лонгах
    "max_short_exposure_pct":  10.0,  # макс % депозита в шортах
    "max_open_by_regime": {          # лимит сделок по BTC режиму
        "trend_up":   40,
        "trend_down": 30,
        "chop":       20,
        "volatile":   10,
        "normal":     30,
        "unknown":    20,
    },
    "min_sl_pct":         1.5,    # мин. расстояние стопа от цены (%)
    "min_rr":             2.0,    # мин. соотношение риск/прибыль
    "max_position_usdt":  10_000, # макс. размер позиции в USDT

    # ── Telegram ─────────────────────────────
    "telegram_token":   BOT_CFG["token"],
    "telegram_chat_id": BOT_CFG["chat_id"],

    # ── Логирование ──────────────────────────
    "log_file":   "system.log",
    "log_level":  "INFO",
}


# ─────────────────────────────────────────────
#  НАСТРОЙКА ЛОГГЕРА
# ─────────────────────────────────────────────

def setup_logger(log_file: str, level: str) -> logging.Logger:
    logger = logging.getLogger("main")
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))

    fmt = logging.Formatter(
        "%(asctime)s  %(levelname)-8s  [%(name)s]  %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)

    ch = logging.StreamHandler()
    ch.setFormatter(fmt)
    logger.addHandler(ch)

    # Подавляем шум от apscheduler
    logging.getLogger("apscheduler").setLevel(logging.WARNING)
    return logger


# ─────────────────────────────────────────────
#  СИСТЕМА
# ─────────────────────────────────────────────

class TradingSystem:
    """
    Главный класс системы.
    Инициализирует все модули и запускает планировщик.
    """

    def __init__(self, cfg: dict):
        self.cfg       = cfg
        self.logger    = setup_logger(cfg["log_file"], cfg["log_level"])
        self.db        = DB(cfg["db_path"])
        self.trailing  = TrailingStopManager()
        self.notifier  = TelegramNotifier(
            token   = cfg["telegram_token"],
            chat_id = cfg["telegram_chat_id"],
        )
        self.scheduler = BackgroundScheduler(timezone="UTC")
        self._running  = False

        # Конфиги модулей — берём из мастер-конфига
        self.scan_cfg    = {**SCAN_CFG,
                            "top_symbols":        cfg["top_symbols"],
                            "timeframes":         cfg["timeframes"],
                            "min_score_to_save":  cfg["min_score_save"]}
        self.filter_cfg  = FILTER_CFG.copy()
        self.tracker_cfg = {**TRACKER_CFG,
                            "check_interval_minutes": cfg["tracker_interval"],
                            "telegram_token":   cfg["telegram_token"],
                            "telegram_chat_id": cfg["telegram_chat_id"]}
        self.opt_cfg     = OPT_CFG.copy()

    # ─────────────────────────────────────────
    #  ЗАДАЧИ ПЛАНИРОВЩИКА
    # ─────────────────────────────────────────

    def job_scan_and_filter(self):
        """
        Сканер + AI-фильтр в одной задаче.
        После фильтрации — опционально открывает сделки.
        """
        job_start = datetime.now(timezone.utc)
        self.logger.info("━" * 50)
        self.logger.info("JOB: scan_and_filter")

        try:
            # 1. Сканируем паттерны
            signals = run_scan(
                cfg     = self.scan_cfg,
                db      = self.db,
                logger  = logging.getLogger("scanner"),
            )

            if not signals:
                self.logger.info("Сканер: сигналов не найдено")
                return

            self.logger.info(f"Сканер нашёл {len(signals)} сигналов → запускаю фильтр")

            # 2. AI-фильтр
            from signal_scorer import run_scorer_filter
            filter_result = run_scorer_filter(
                db      = self.db,
                logger  = logging.getLogger("scorer"),
                verbose = False,
            )

            passed = filter_result.get("signals", [])
            self.logger.info(
                f"Скорер: {filter_result['processed']} → "
                f"✅ {filter_result['passed']} прошли  "
                f"❌ {filter_result['rejected']} отклонены"
            )

            # 3. Telegram-алерты по прошедшим сигналам
            for sig_data in passed:
                ai_score = sig_data.get("ai_score", 0)
                if ai_score >= self.cfg.get("min_ai_score_trade", 4.5):
                   self.notifier.signal({**sig_data, "ai_filter_score": ai_score})

            # 4. Открываем бумажные сделки (если включено)
            if self.cfg["auto_open_trades"] and passed:
                self._open_trades_from_signals(passed)

        except Exception as e:
            self.logger.error(f"job_scan_and_filter: {e}", exc_info=True)

        elapsed = (datetime.now(timezone.utc) - job_start).total_seconds()
        self.logger.info(f"job_scan_and_filter завершён за {elapsed:.1f}с")

    def job_tracker(self):
        """Проверяет открытые сделки каждые N минут."""
        self.logger.debug("JOB: tracker")
        try:
            stats = run_tracker(
                db       = self.db,
                logger   = logging.getLogger("tracker"),
                trailing = self.trailing,
                cfg      = self.tracker_cfg,
            )
            if stats["closed"] > 0:
                self.logger.info(
                    f"Tracker: закрыто {stats['closed']}  "
                    f"открыто {stats['still_open']}"
                )
        except Exception as e:
            self.logger.error(f"job_tracker: {e}", exc_info=True)

    def job_optimizer(self):
        self.logger.info("JOB: claude_analyst")
        try:
            from claude_analyst import run_analyst, ANALYST_CFG

            cfg = ANALYST_CFG.copy()
            cfg["telegram_token"] = self.cfg["telegram_token"]
            cfg["telegram_chat_id"] = self.cfg["telegram_chat_id"]

            result = run_analyst(
                db=self.db,
                logger=logging.getLogger("analyst"),
                cfg=cfg,
            )

            if result.get("saved"):
                self.logger.info(
                    f"Claude Analyst: параметры обновлены → "
                    f"v{result['new_version']}"
                )
            else:
                self.logger.info(
                    f"Claude Analyst: {result.get('status')} — "
                    f"{result.get('reason', '')}"
                )

        except Exception as e:
            self.logger.error(f"job_optimizer: {e}", exc_info=True)

    def job_morning_brief(self):
        """Утренняя сводка в Telegram."""
        self.logger.info("JOB: morning_brief")
        try:
            send_morning_brief(
                {"token": self.cfg["telegram_token"],
                 "chat_id": self.cfg["telegram_chat_id"]},
                self.db, logging.getLogger("telegram"),
            )
        except Exception as e:
            self.logger.error(f"job_morning_brief: {e}", exc_info=True)

    def job_evening_summary(self):
        """Вечерний итог в Telegram."""
        self.logger.info("JOB: evening_summary")
        try:
            send_evening_summary(
                {"token": self.cfg["telegram_token"],
                 "chat_id": self.cfg["telegram_chat_id"]},
                self.db, logging.getLogger("telegram"),
            )
        except Exception as e:
            self.logger.error(f"job_evening_summary: {e}", exc_info=True)

    # ─────────────────────────────────────────
    #  ОТКРЫТИЕ СДЕЛОК
    # ─────────────────────────────────────────

    def _open_trades_from_signals(self, passed_signals: list[dict]):
        """
        Открывает бумажные сделки по сигналам прошедшим AI-фильтр.
        Соблюдает лимит max_open_trades.
        """
        open_trades = self.db.get_open_trades()

        # ── Exposure engine ──────────────────────────────────
        # Лимит по BTC режиму
        from signal_scorer import _get_klines, _btc_regime
        df_btc      = _get_klines("BTCUSDT", "15m", 100)
        btc_regime  = "unknown"
        if df_btc is not None:
            btc_regime, _ = _btc_regime(df_btc)

        regime_limits = self.cfg.get("max_open_by_regime", {})
        max_by_regime = regime_limits.get(btc_regime,
                        self.cfg["max_open_trades"])
        max_allowed   = min(self.cfg["max_open_trades"], max_by_regime)

        # Лимит по направлению (exposure)
        deposit      = self.cfg["deposit_usdt"]
        risk_pct     = self.cfg["risk_per_trade_pct"] / 100
        risk_per_trade = deposit * risk_pct

        open_longs  = sum(1 for t in open_trades if t["direction"]=="long")
        open_shorts = sum(1 for t in open_trades if t["direction"]=="short")
        max_longs   = int(self.cfg.get("max_long_exposure_pct",  15) / 100
                          * deposit / risk_per_trade)
        max_shorts  = int(self.cfg.get("max_short_exposure_pct", 10) / 100
                          * deposit / risk_per_trade)

        slots = max_allowed - len(open_trades)
        if slots <= 0:
            self.logger.info(
                f"Лимит {max_allowed} сделок достигнут "
                f"[режим BTC: {btc_regime}] — не открываю"
            )
            return

        self.logger.debug(
            f"Exposure: открыто={len(open_trades)}/{max_allowed} "
            f"longs={open_longs}/{max_longs} "
            f"shorts={open_shorts}/{max_shorts} "
            f"BTC={btc_regime}"
        )

        # Сортируем по probability (если есть) иначе по ai_score
        sorted_signals = sorted(
            passed_signals,
            key=lambda x: x.get("probability",
                         x.get("ai_score", 0) / 10),
            reverse=True,
        )

        opened = 0
        for sig_data in sorted_signals:
            if opened >= slots:
                break

            # ai_score может быть в поле ai_score или ai_filter_score
            ai_score = (sig_data.get("ai_score")
                        or sig_data.get("ai_filter_score")
                        or 0)
            if ai_score < self.cfg["min_ai_score_trade"]:
                self.logger.debug(
                    f"  Пропускаю {sig_data.get('symbol')}: "
                    f"ai_score={ai_score:.1f} < {self.cfg['min_ai_score_trade']}"
                )
                continue

            sig = sig_data

            # Не открываем если уже есть открытая по этой монете
            existing_symbols = {t["symbol"] for t in open_trades}
            if sig.get("symbol") in existing_symbols:
                self.logger.debug(
                    f"  Пропускаю {sig.get('symbol')}: уже есть открытая позиция"
                )
                continue

            signal_id  = sig.get("id") or sig.get("signal_id")
            entry      = float(sig.get("price_at_signal") or sig.get("price") or 0)
            stop_level = float(sig.get("stop_level") or sig.get("stop") or 0)
            target     = float(sig.get("target") or sig.get("take_profit") or 0)

            if not all([signal_id, entry, stop_level, target]):
                self.logger.warning(
                    f"  Пропускаю {sig.get('symbol')}: нет полей "
                    f"(id={signal_id} entry={entry} sl={stop_level} tp={target})"
                )
                continue

            # bull → long, bear → short
            direction_mapped = ("long" if sig.get("direction") == "bull"
                                else "short")

            # Исправляем логику SL/TP по направлению
            if direction_mapped == "long":
                sl_final = min(stop_level, entry * 0.999)
                tp_final = max(target,     entry * 1.001)
            else:
                sl_final = max(stop_level, entry * 1.001)
                tp_final = min(target,     entry * 0.999)

            # ── Проверка минимального расстояния стопа ──────────────
            # Стоп должен быть хотя бы MIN_SL_PCT% от цены входа
            # иначе любой шум выбьет сделку
            MIN_SL_PCT = self.cfg.get("min_sl_pct", 0.8) / 100
            sl_dist    = abs(entry - sl_final) / entry

            if sl_dist < MIN_SL_PCT:
                old_sl = sl_final
                if direction_mapped == "long":
                    sl_final = entry * (1 - MIN_SL_PCT)
                else:
                    sl_final = entry * (1 + MIN_SL_PCT)
                self.logger.info(
                    f"  ⚠️  {sig.get('symbol')}: стоп расширен "
                    f"{old_sl:.6g} → {sl_final:.6g} "
                    f"(был {sl_dist*100:.3f}% < мин {MIN_SL_PCT*100:.1f}%)"
                )

            # ── Проверка минимального RR ─────────────────────────────
            tp_dist  = abs(tp_final - entry)
            sl_dist2 = abs(entry - sl_final)
            rr       = tp_dist / sl_dist2 if sl_dist2 > 0 else 0

            MIN_RR = self.cfg.get("min_rr", 1.5)
            if rr < MIN_RR:
                self.logger.debug(
                    f"  Пропускаю {sig.get('symbol')}: RR={rr:.2f} < мин {MIN_RR}"
                )
                continue

            # ── Расчёт размера позиции (фиксированный % риска) ───────
            risk_pct      = self.cfg["risk_per_trade_pct"] / 100
            deposit       = self.cfg["deposit_usdt"]
            risk_usdt     = deposit * risk_pct
            risk_per_unit = abs(entry - sl_final)
            if risk_per_unit <= 0:
                continue

            # Ограничение максимального размера позиции
            MAX_POS_USDT  = self.cfg.get("max_position_usdt", 50_000)
            position_size = min(
                round(risk_usdt / risk_per_unit, 4),
                round(MAX_POS_USDT / entry, 4),
            )

            # Проверяем лимит по направлению
            if direction_mapped == "long" and open_longs >= max_longs:
                self.logger.info(
                    f"  Пропускаю {sig.get('symbol')}: "
                    f"лонг лимит {open_longs}/{max_longs}"
                )
                continue
            if direction_mapped == "short" and open_shorts >= max_shorts:
                self.logger.info(
                    f"  Пропускаю {sig.get('symbol')}: "
                    f"шорт лимит {open_shorts}/{max_shorts}"
                )
                continue

            # ── Feature logging ──────────────────────────────
            # Сохраняем все фичи скорера для будущего XGBoost
            import json as _json
            score_detail = sig_data.get("score_detail", {})
            # ── Расширенные features для XGBoost ──────────────
            import math as _math
            _now_utc  = __import__("datetime").datetime.now(__import__("datetime").timezone.utc)
            _hour     = _now_utc.hour
            _dow      = _now_utc.weekday()  # 0=пн, 6=вс

            # RR и параметры сделки
            _sl_dist  = abs(entry - sl_final) if sl_final > 0 else 0
            _tp_dist  = abs(tp_final - entry) if tp_final > 0 else 0
            _rr_plan  = _tp_dist / _sl_dist if _sl_dist > 0 else 0
            _stop_pct = _sl_dist / entry * 100 if entry > 0 else 0
            _tp_pct   = _tp_dist / entry * 100 if entry > 0 else 0

            # Дистанции до уровней
            _res      = float(sig.get("resistance") or 0)
            _sup      = float(sig.get("support") or 0)
            _dist_res = abs(entry - _res) / entry * 100 if entry > 0 and _res > 0 else 0
            _dist_sup = abs(entry - _sup) / entry * 100 if entry > 0 and _sup > 0 else 0
            _range_w  = abs(_res - _sup) / entry * 100 if entry > 0 and _res > 0 and _sup > 0 else 0

            # Winrate символа за 30 дней
            try:
                _sym_rows = self.db.conn.execute("""
                    SELECT COUNT(*) n, SUM(CASE WHEN outcome='win' THEN 1 ELSE 0 END) wins
                    FROM results r
                    LEFT JOIN trades t ON r.trade_id=t.id
                    WHERE t.symbol=? AND r.exit_time > datetime('now','-30 days')
                """, (sig["symbol"],)).fetchone()
                _sym_wr = round(_sym_rows["wins"]/_sym_rows["n"]*100, 1) if _sym_rows["n"] >= 3 else None
                _sym_n  = _sym_rows["n"]
            except Exception:
                _sym_wr = None
                _sym_n  = 0

            # Недавние стопы по символу за 24ч
            try:
                _stops = self.db.conn.execute("""
                    SELECT COUNT(*) n FROM results r
                    LEFT JOIN trades t ON r.trade_id=t.id
                    WHERE t.symbol=? AND r.exit_time > datetime('now','-24 hours')
                    AND t.exit_reason='stop_hit'
                """, (sig["symbol"],)).fetchone()["n"]
            except Exception:
                _stops = 0

            # OI/funding — запрашиваем напрямую
            _flow_detail = score_detail.get("flow_detail", {})
            try:
                from signal_scorer import _get_funding, _get_klines, _atr
                _funding = _get_funding(sig["symbol"])
                _funding_rate = _funding.get("rate_pct", None)
                _df_sym = _get_klines(sig["symbol"], sig.get("timeframe","1h"), 50)
                _atr_val = _atr(_df_sym) if _df_sym is not None else None
                _atr_pct = round(_atr_val / float(sig.get("price_at_signal") or 1) * 100, 4) if _atr_val else None
            except Exception:
                _funding_rate = None
                _atr_pct = None

            features = {
                # Группы скорера
                "g_technical":  score_detail.get("group_scores", {}).get("Technical"),
                "g_pattern":    score_detail.get("group_scores", {}).get("Pattern"),
                "g_market":     score_detail.get("group_scores", {}).get("Market"),
                "g_flow":       score_detail.get("group_scores", {}).get("Flow"),
                "g_history":    score_detail.get("group_scores", {}).get("History"),
                # Итоговые скорера
                "interaction":  score_detail.get("interaction_bonus"),
                "regime":       score_detail.get("regime"),
                "regime_mult":  score_detail.get("regime_mult"),
                "final_score":  score_detail.get("final_score"),
                "probability":  score_detail.get("probability"),
                "hard_passed":  score_detail.get("hard_passed"),
                "ai_score":     ai_score,
                # Рыночные фичи
                "rsi":          sig.get("rsi"),
                "volume_ratio": sig.get("volume_ratio"),
                "impulse_pct":  sig.get("impulse_pct"),
                "compression":  sig.get("compression_pct"),
                "near_break":   sig.get("near_break_pct"),
                "btc_regime":   btc_regime,
                "session_hour": _hour,
                # Временные фичи
                "hour_sin":     round(_math.sin(2 * _math.pi * _hour / 24), 4),
                "hour_cos":     round(_math.cos(2 * _math.pi * _hour / 24), 4),
                "dow_sin":      round(_math.sin(2 * _math.pi * _dow / 7), 4),
                "dow_cos":      round(_math.cos(2 * _math.pi * _dow / 7), 4),
                "is_weekend":   1 if _dow >= 5 else 0,
                # Параметры сделки (самые важные по XGBoost!)
                "rr_planned":   round(_rr_plan, 3),
                "tp_pct":       round(_tp_pct, 3),
                "stop_pct":     round(_stop_pct, 3),
                "rr_to_stop":   round(_rr_plan, 3),
                # Уровни
                "dist_to_res":  round(_dist_res, 3),
                "dist_to_sup":  round(_dist_sup, 3),
                "range_width":  round(_range_w, 3),
                # История символа
                "symbol_wr_30d":    _sym_wr,
                "symbol_n_30d":     _sym_n,
                "recent_stops_24h": _stops,
                # Взаимодействия (важные по XGBoost)
                "impulse_x_pattern": round(
                    float(sig.get("impulse_pct") or 0) *
                    float(score_detail.get("group_scores", {}).get("Pattern") or 5) / 10, 3),
                "compression_x_volume": round(
                    float(sig.get("compression_pct") or 0) *
                    float(sig.get("volume_ratio") or 1), 3),
                # Направление и таймфрейм
                "direction_long": 1 if direction_mapped == "long" else 0,
                "tf_1h":         1 if sig.get("timeframe") == "1h" else 0,
                "tf_15m":        1 if sig.get("timeframe") == "15m" else 0,
                "vol_declining":  1 if sig.get("vol_declining") else 0,
                # Funding rate и ATR
                "funding_rate":   _funding_rate,
                "oi_change":      _flow_detail.get("oi_change"),
                "atr_percentile": _atr_pct,
                # Candle efficiency (насколько свеча эффективна)
                "candle_efficiency": (
                    abs(float(sig.get("price_at_signal") or 0) - float(sig.get("resistance") or 0)) /
                    (float(sig.get("resistance") or 1) - float(sig.get("support") or 0))
                    if (sig.get("resistance") and sig.get("support") and
                        float(sig.get("resistance",1)) != float(sig.get("support",0)))
                    else None
                ),
            }

            try:
                trade_id = self.db.open_trade(
                    signal_id     = signal_id,
                    symbol        = sig["symbol"],
                    timeframe     = sig.get("timeframe", "5m"),
                    direction     = direction_mapped,
                    entry_price   = entry,
                    stop_loss     = sl_final,
                    take_profit   = tp_final,
                    position_size = position_size,
                    is_paper      = self.cfg["paper_only"],
                )
                # Сохраняем features в signals таблицу
                if trade_id and signal_id:
                    self.db.conn.execute(
                        "UPDATE signals SET raw_json=json_patch(COALESCE(raw_json,'{}'), ?) WHERE id=?",
                        (_json.dumps({"features": features}), signal_id)
                    )
                    self.db.conn.commit()
                # ── LIVE ОРДЕР (параллельно с paper) ─────────────────
                live = LIVE_CFG.copy()
                if live.get("enabled") and BYBIT_AVAILABLE and trade_id:
                    self.logger.info(
                        f"  🔍 Live проверка: {sig['symbol']} {direction_mapped} "
                        f"AI={ai_score:.1f} RR={rr:.2f}"
                    )
                    live_ok = True
                    reasons = []

                    if ai_score < live["min_ai_score"]:
                        live_ok = False
                        reasons.append(f"AI={ai_score:.1f}<{live['min_ai_score']}")

                    if rr < live["min_rr"]:
                        live_ok = False
                        reasons.append(f"RR={rr:.2f}<{live['min_rr']}")

                    pat_en = sig.get("pattern_en", sig.get("pattern", "")).lower()
                    if live["only_patterns"] and not any(p in pat_en for p in live["only_patterns"]):
                        live_ok = False
                        reasons.append("паттерн не в списке")

                    if live["only_direction"] and direction_mapped != live["only_direction"]:
                        live_ok = False
                        reasons.append(f"направление {direction_mapped}")

                    # Независимые live лимиты
                    live_open = self.db.conn.execute(
                        "SELECT COUNT(*) FROM trades WHERE is_paper=0 AND status='paper'"
                    ).fetchone()[0]
                    live_longs = self.db.conn.execute(
                        "SELECT COUNT(*) FROM trades WHERE is_paper=0 AND status='paper' AND direction='long'"
                    ).fetchone()[0]
                    live_shorts = self.db.conn.execute(
                        "SELECT COUNT(*) FROM trades WHERE is_paper=0 AND status='paper' AND direction='short'"
                    ).fetchone()[0]

                    # Лимит по BTC режиму (свой для live)
                    live_regime_limits = live.get("max_by_regime", {})
                    live_max = live_regime_limits.get(btc_regime, live.get("max_open_trades", 5))
                    live_max = min(live_max, live.get("max_open_trades", 5))

                    if live_open >= live_max:
                        live_ok = False
                        reasons.append(f"лимит {live_open}/{live_max} [{btc_regime}]")
                    elif direction_mapped == "long" and live_longs >= live.get("max_longs", 3):
                        live_ok = False
                        reasons.append(f"лонг лимит {live_longs}/{live.get('max_longs',3)}")
                    elif direction_mapped == "short" and live_shorts >= live.get("max_shorts", 5):
                        live_ok = False
                        reasons.append(f"шорт лимит {live_shorts}/{live.get('max_shorts',5)}")

                    if live_ok:
                        try:
                            import os
                            ak = self.cfg.get("bybit_api_key") or os.environ.get("BYBIT_API_KEY", "")
                            sk = self.cfg.get("bybit_api_secret") or os.environ.get("BYBIT_API_SECRET", "")
                            bybit    = BybitOrderClient(ak, sk, logger=self.logger)
                            live_qty = calc_live_size(
                                live["deposit"], live["risk_pct"],
                                entry, sl_final, live["leverage"]
                            )
                            side  = "Buy" if direction_mapped == "long" else "Sell"
                            order = bybit.place_order(
                                symbol=sig["symbol"], side=side,
                                qty=live_qty, sl=sl_final, tp=tp_final,
                                leverage=live["leverage"],
                            )
                            if order["ok"]:
                                # Помечаем сделку как live в БД
                                if trade_id:
                                    self.db.conn.execute(
                                        "UPDATE trades SET is_paper=0, order_id=? WHERE id=?",
                                        (order["order_id"], trade_id)
                                    )
                                    self.db.conn.commit()
                                # Устанавливаем трейлинг стоп
                                trail_pct = live.get("trailing_pct", 1.5)
                                time.sleep(0.5)
                                bybit.set_trailing_stop(
                                    sig["symbol"],
                                    trailing_pct = trail_pct,
                                )
                                self.logger.info(
                                    f"  💰 LIVE: {sig['symbol']} {side} "
                                    f"qty={live_qty} orderId={order['order_id']} "
                                    f"trailing={trail_pct}%"
                                )
                                self.notifier.custom(
                                    f"💰 <b>LIVE #{trade_id}</b>\n\n"
                                    f"{'↑ LONG' if direction_mapped=='long' else '↓ SHORT'} "
                                    f"<b>{sig['symbol']}</b>\n"
                                    f"Вход: <code>{entry:.6g}</code>\n"
                                    f"TP: <code>{tp_final:.6g}</code>  "
                                    f"SL: <code>{sl_final:.6g}</code>\n"
                                    f"RR: {rr:.2f}  AI: {ai_score:.1f}\n"
                                    f"Размер: {live_qty} конт.\n"
                                    f"📍 Trailing: {trail_pct}%  "
                                    f"Риск: ~${live['deposit']*live['risk_pct']/100:.2f}"
                                )
                            else:
                                self.logger.error(f"  ❌ LIVE ошибка: {order.get('error')}")
                        except Exception as e:
                            self.logger.error(f"  ❌ LIVE исключение: {e}")
                    else:
                        self.logger.info(f"  ⚡ Live пропущен: {', '.join(reasons)}")

                # ── РЕАЛЬНЫЙ ОРДЕР (если paper_only=False) ───────────
                if not self.cfg["paper_only"] and BYBIT_AVAILABLE and trade_id:
                    import os
                    api_key    = self.cfg.get("bybit_api_key") or os.environ.get("BYBIT_API_KEY", "")
                    api_secret = self.cfg.get("bybit_api_secret") or os.environ.get("BYBIT_API_SECRET", "")
                    if api_key and api_secret:
                        try:
                            bybit  = BybitOrderClient(api_key, api_secret, logger=self.logger)
                            live_dep = self.cfg.get("live_deposit", 100)
                            live_lev = self.cfg.get("live_leverage", 3)
                            live_rsk = self.cfg.get("live_risk_pct", 1.0)
                            live_qty = calc_live_size(live_dep, live_rsk, entry, sl_final, live_lev)
                            side     = "Buy" if direction_mapped == "long" else "Sell"
                            order    = bybit.place_order(
                                symbol   = sig["symbol"],
                                side     = side,
                                qty      = live_qty,
                                sl       = sl_final,
                                tp       = tp_final,
                                leverage = live_lev,
                            )
                            if order["ok"]:
                                # Сохраняем order_id в БД
                                self.db.conn.execute(
                                    "UPDATE trades SET order_id=? WHERE id=?",
                                    (order["order_id"], trade_id)
                                )
                                self.db.conn.commit()
                                # Трейлинг стоп
                                time.sleep(0.5)
                                trail_pct = self.cfg.get("live_trailing_pct", 1.5)
                                bybit.set_trailing_stop(
                                    sig["symbol"],
                                    trailing_pct = trail_pct,
                                )
                                self.logger.info(
                                    f"  💰 LIVE ордер: {sig['symbol']} {side} "
                                    f"qty={live_qty} orderId={order['order_id']} "
                                    f"trailing={trail_pct}%"
                                )
                            else:
                                self.logger.error(
                                    f"  ❌ LIVE ордер FAILED: {order.get('error')} — "+
                                    f"сделка #{trade_id} остаётся paper"
                                )
                        except Exception as e:
                            self.logger.error(f"  ❌ bybit_order error: {e}")
                    else:
                        self.logger.warning("  ⚠️  LIVE режим но API ключи не установлены!")
                # ─────────────────────────────────────────────────────

                opened += 1
                mode = "💰 LIVE" if not self.cfg["paper_only"] else "paper"
                self.logger.info(
                    f"  📋 [{mode}] Открыта сделка #{trade_id}: "
                    f"{sig['symbol']} {'↑ LONG' if direction_mapped=='long' else '↓ SHORT'}  "
                    f"вход={entry:.6g}  SL={sl_final:.6g}  TP={tp_final:.6g}  "
                    f"RR={rr:.2f}  size={position_size:.4g}  AI={ai_score:.1f}"
                )
                self.notifier.custom(
                    f"📋 <b>ОТКРЫТА #{trade_id}</b>\n\n"
                    f"{'↑ LONG' if direction_mapped=='long' else '↓ SHORT'} "
                    f"<b>{sig['symbol']}</b> [{sig.get('timeframe','?')}]\n"
                    f"Вход: <code>{entry:.6g}</code>\n"
                    f"TP:   <code>{tp_final:.6g}</code>\n"
                    f"SL:   <code>{sl_final:.6g}</code>\n"
                    f"RR:   {rr:.2f}   AI: {ai_score:.1f}\n"
                    f"📊 {sig.get('pattern','')}"
                )
            except Exception as e:
                self.logger.warning(f"Не удалось открыть сделку: {e}")
        if opened:
            self.logger.info(f"Открыто {opened} новых сделок")

    # ─────────────────────────────────────────
    #  ОБРАБОТЧИК СОБЫТИЙ ПЛАНИРОВЩИКА
    # ─────────────────────────────────────────

    def _on_job_event(self, event):
        if event.exception:
            self.logger.error(
                f"Задача {event.job_id} упала: {event.exception}"
            )

    # ─────────────────────────────────────────
    #  СТАРТ / СТОП
    # ─────────────────────────────────────────

    def start(self):
        self._running = True
        cfg = self.cfg

        self.logger.info("▶" * 50)
        self.logger.info("  TRADING SYSTEM STARTING")
        self.logger.info("▶" * 50)
        self.logger.info(f"  БД:            {cfg['db_path']}")
        self.logger.info(f"  Режим:         {'📋 PAPER ONLY' if cfg['paper_only'] else '💰 LIVE'}")
        self.logger.info(f"  Депозит:       ${cfg['deposit_usdt']:,}")
        self.logger.info(f"  Риск/сделку:   {cfg['risk_per_trade_pct']}%  "
                         f"= ${cfg['deposit_usdt'] * cfg['risk_per_trade_pct'] / 100:,.0f}")
        self.logger.info(f"  Макс.сделок:   {cfg['max_open_trades']}")
        self.logger.info(f"  Таймфреймы:    {cfg['timeframes']}")
        self.logger.info(f"  Топ монет:     {cfg['top_symbols']}")
        self.logger.info(f"  Сканер:        каждые {cfg['scan_interval']} мин")
        self.logger.info(f"  Трекер:        каждые {cfg['tracker_interval']} мин")
        self.logger.info(f"  Оптимизатор:   {cfg['optimizer_hour']}:00 UTC")
        self.logger.info("")

        # Регистрируем слушатель ошибок
        self.scheduler.add_listener(
            self._on_job_event,
            EVENT_JOB_ERROR | EVENT_JOB_MISSED,
        )

        # ── Сканер + фильтр ─────────────────
        self.scheduler.add_job(
            self.job_scan_and_filter,
            trigger      = "interval",
            minutes      = cfg["scan_interval"],
            id           = "scan_filter",
            next_run_time = (datetime.now(timezone.utc)
                             + timedelta(seconds=5)),
            max_instances = 1,
            coalesce      = True,
        )

        # ── Трекер ──────────────────────────
        self.scheduler.add_job(
            self.job_tracker,
            trigger      = "interval",
            minutes      = cfg["tracker_interval"],
            id           = "tracker",
            next_run_time = (datetime.now(timezone.utc)
                             + timedelta(seconds=10)),
            max_instances = 1,
            coalesce      = True,
        )

        # ── Оптимизатор (раз в сутки) ───────
        self.scheduler.add_job(
            self.job_optimizer,
            trigger = "cron",
            hour    = cfg["optimizer_hour"],
            minute  = 0,
            id      = "optimizer",
        )

        # ── Telegram сводки ─────────────────
        self.scheduler.add_job(
            self.job_morning_brief,
            trigger = "cron",
            hour    = cfg["morning_brief_hour"],
            minute  = 0,
            id      = "morning_brief",
        )
        self.scheduler.add_job(
            self.job_evening_summary,
            trigger = "cron",
            hour    = cfg["evening_brief_hour"],
            minute  = 0,
            id      = "evening_summary",
        )

        # ── Telegram polling (команды) ───────
        if cfg["telegram_token"] and cfg["telegram_chat_id"]:
            start_polling_thread(
                cfg    = {"token": cfg["telegram_token"],
                          "chat_id": cfg["telegram_chat_id"],
                          **BOT_CFG},
                db     = self.db,
                logger = logging.getLogger("telegram"),
            )
            self.logger.info("  Telegram-бот: polling запущен")
        else:
            self.logger.info("  Telegram-бот: не настроен (token/chat_id пусты)")

        self.scheduler.start()

        # Уведомляем о старте
        self.notifier.custom(
            f"🚀 <b>Торговая система запущена</b>\n"
            f"{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}\n"
            f"Режим: {'📋 paper' if cfg['paper_only'] else '💰 LIVE'}\n"
            f"Депозит: ${cfg['deposit_usdt']:,}"
        )

        self.logger.info("\n  Система запущена. Ctrl+C для остановки.\n")

        # ── Главный цикл — держим процесс ───
        try:
            while self._running:
                time.sleep(1)
        except KeyboardInterrupt:
            self.stop()

    def stop(self):
        self.logger.info("\n  Останавливаю систему...")
        self._running = False
        self.scheduler.shutdown(wait=False)
        self.notifier.custom("⏹ <b>Торговая система остановлена</b>")
        self.db.close()
        self.logger.info("  Система остановлена. До свидания!")


# ─────────────────────────────────────────────
#  КОМАНДЫ СТАТУСА / РАЗОВЫЕ ПРОГОНЫ
# ─────────────────────────────────────────────

def print_status(cfg: dict):
    """Показать текущий статус без запуска системы."""
    from tracker import print_open_trades, print_recent_results

    db = DB(cfg["db_path"])

    print(f"\n{'═'*60}")
    print(f"  СТАТУС ТОРГОВОЙ СИСТЕМЫ")
    print(f"  {datetime.now().strftime('%Y-%m-%d %H:%M')}")
    print(f"{'═'*60}\n")

    # Параметры
    params = db.get_active_params()
    ver    = db._active_params_version()
    print(f"  Параметры v{ver}:")
    for k, v in params.items():
        print(f"    {k:<28} = {v}")

    # Статистика
    stats = db.get_stats()
    print(f"\n  Статистика всех сделок:")
    print(f"    Сделок:         {stats.get('total', 0)}")
    print(f"    Winrate:        {stats.get('winrate_%', 0)}%")
    print(f"    Avg R:          {stats.get('avg_r', 0)}")
    print(f"    Total R:        {stats.get('total_r', 0)}")
    print(f"    Profit Factor:  {stats.get('profit_factor', 0)}")

    # Паттерны
    pat = db.get_pattern_stats()
    if pat:
        print(f"\n  Паттерны (топ-5):")
        print(f"    {'Паттерн':<35} {'N':>4} {'WR%':>6} {'avgR':>7}")
        for p in pat[:5]:
            print(f"    {p['pattern']:<35} "
                  f"{p['total']:>4} "
                  f"{p['winrate_%']:>5.1f}% "
                  f"{p['avg_r']:>7.3f}")

    print_open_trades(db)
    print_recent_results(db, n=10)

    db.close()


def run_once(cfg: dict):
    """Запустить один полный цикл: скан → фильтр → трекер."""
    logger   = setup_logger(cfg["log_file"], cfg["log_level"])
    db       = DB(cfg["db_path"])
    trailing = TrailingStopManager()

    logger.info("═" * 50)
    logger.info("РАЗОВЫЙ ПРОГОН")
    logger.info("═" * 50)

    scan_cfg = {**SCAN_CFG,
                "top_symbols":       cfg["top_symbols"],
                "timeframes":        cfg["timeframes"],
                "min_score_to_save": cfg["min_score_save"]}

    # Сканер
    logger.info("\n[1/3] СКАНЕР")
    signals = run_scan(scan_cfg, db, logger)
    logger.info(f"Найдено сигналов: {len(signals)}")

    # Фильтр
    logger.info("\n[2/3] AI-ФИЛЬТР")
    result = run_filter(db, logger)
    logger.info(f"Прошли фильтр: {result['passed']} / {result['processed']}")

    # Трекер
    logger.info("\n[3/3] ТРЕКЕР")
    stats = run_tracker(db, logger, trailing, TRACKER_CFG)
    logger.info(f"Закрыто сделок: {stats['closed']}")

    # Итог
    logger.info("\n" + "═" * 50)
    print_status(cfg)

    db.close()


# ─────────────────────────────────────────────
#  ТОЧКА ВХОДА
# ─────────────────────────────────────────────

def parse_args():
    p = argparse.ArgumentParser(
        description="Торговая система — замкнутый цикл с обратной связью",
        formatter_class=argparse.RawTextHelpFormatter,
    )
    p.add_argument("--db",          default=SYSTEM_CFG["db_path"],
                   help="Путь к БД (по умолч. trading.db)")
    p.add_argument("--paper-only",  action="store_true", default=True,
                   help="Только бумажная торговля (по умолч. включено)")
    p.add_argument("--live",        action="store_true",
                   help="⚠️  Реальная торговля (требует Bybit/Binance API)")
    p.add_argument("--scan-only",   action="store_true",
                   help="Запустить только сканер (без трекера и оптимизатора)")
    p.add_argument("--once",        action="store_true",
                   help="Один полный прогон и выход")
    p.add_argument("--status",      action="store_true",
                   help="Показать статус системы и выйти")
    p.add_argument("--optimize",    action="store_true",
                   help="Запустить только оптимизатор и выйти")
    p.add_argument("--top",         type=int,
                   default=SYSTEM_CFG["top_symbols"],
                   help="Топ-N монет для сканирования")
    p.add_argument("--tf",          nargs="+",
                   default=SYSTEM_CFG["timeframes"],
                   help="Таймфреймы (напр. --tf 5m 15m)")
    p.add_argument("--scan-interval", type=int,
                   default=SYSTEM_CFG["scan_interval"],
                   help="Интервал сканирования (минут)")
    p.add_argument("--deposit",     type=float,
                   default=SYSTEM_CFG["deposit_usdt"],
                   help="Размер депозита в USDT")
    p.add_argument("--risk",        type=float,
                   default=SYSTEM_CFG["risk_per_trade_pct"],
                   help="Риск на сделку в %% от депозита")
    p.add_argument("--max-trades",  type=int,
                   default=SYSTEM_CFG["max_open_trades"],
                   help="Макс. одновременных открытых сделок")
    p.add_argument("--token",       default=SYSTEM_CFG["telegram_token"],
                   help="Telegram bot token")
    p.add_argument("--chat-id",     default=SYSTEM_CFG["telegram_chat_id"],
                   help="Telegram chat ID")
    p.add_argument("--verbose",     action="store_true",
                   help="Подробное логирование")
    return p.parse_args()


def main():
    args = parse_args()

    cfg = SYSTEM_CFG.copy()
    cfg["db_path"]           = args.db
    cfg["paper_only"]        = not args.live
    cfg["top_symbols"]       = args.top
    cfg["timeframes"]        = args.tf
    cfg["scan_interval"]     = args.scan_interval
    cfg["deposit_usdt"]      = args.deposit
    cfg["risk_per_trade_pct"] = args.risk
    cfg["max_open_trades"]   = args.max_trades
    cfg["log_level"]         = "DEBUG" if args.verbose else "INFO"
    if args.token:
        cfg["telegram_token"]   = args.token
    if args.chat_id:
        cfg["telegram_chat_id"] = args.chat_id

    # ── Предупреждение для live режима ──────
    if args.live:
        print("\n" + "⚠️ " * 20)
        print("  ВНИМАНИЕ: включён LIVE режим!")
        print("  Система будет торговать РЕАЛЬНЫМИ деньгами!")
        print("  Убедись что:")
        print("    • Бэктест показал стабильный профит")
        print("    • Paper trading работало >2 недель")
        print("    • Подключён Bybit/Binance API (в трекере)")
        print("⚠️ " * 20 + "\n")
        confirm = input("Напиши 'LIVE' для подтверждения: ")
        if confirm.strip() != "LIVE":
            print("Отменено.")
            sys.exit(0)

    # ── Ветки запуска ───────────────────────

    if args.status:
        print_status(cfg)

    elif args.once:
        run_once(cfg)

    elif args.optimize:
        logger = setup_logger(cfg["log_file"], cfg["log_level"])
        db     = DB(cfg["db_path"])
        report = run_optimizer(db, logger, OPT_CFG, force=True)
        print_report(report, db)
        db.close()

    elif args.scan_only:
        # Только сканер в режиме демона
        from scheduled_scanner import ScannerDaemon
        logger = setup_logger(cfg["log_file"], cfg["log_level"])
        db     = DB(cfg["db_path"])
        daemon = ScannerDaemon(cfg, db, logger)
        daemon.start()

    else:
        # Полная система
        system = TradingSystem(cfg)

        # Graceful shutdown по сигналам ОС
        def _shutdown(signum, frame):
            system.stop()
            sys.exit(0)

        signal.signal(signal.SIGINT,  _shutdown)
        signal.signal(signal.SIGTERM, _shutdown)

        system.start()


if __name__ == "__main__":
    main()
