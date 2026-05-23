"""
╔══════════════════════════════════════════════════════════╗
║     БАЗА ДАННЫХ — ТОРГОВАЯ СИСТЕМА                       ║
║                                                          ║
║  Таблицы:                                                ║
║    signals       — найденные паттерны (сырые сигналы)    ║
║    trades        — открытые/закрытые сделки              ║
║    results       — итоги сделок (P&L, RR, исход)         ║
║    params_history — история изменений параметров         ║
║    daily_stats   — агрегированная статистика по дням     ║
║                                                          ║
║  Использование:                                          ║
║    from database import DB                               ║
║    db = DB()           # открывает/создаёт trading.db    ║
║    db.add_signal(...)  # записать сигнал                 ║
║    db.get_stats()      # посмотреть статистику           ║
╚══════════════════════════════════════════════════════════╝
"""

import sqlite3
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


DB_PATH = Path(__file__).parent / "trading.db"


# ─────────────────────────────────────────────
#  СХЕМА ТАБЛИЦ
# ─────────────────────────────────────────────

SCHEMA = """
-- ══════════════════════════════════════════════
--  SIGNALS — сырые сигналы от сканера
--  Каждый найденный паттерн = одна строка
-- ══════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS signals (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,

    -- Идентификация
    symbol          TEXT NOT NULL,          -- BTCUSDT, SOLUSDT ...
    timeframe       TEXT NOT NULL,          -- 5m, 15m, 1h ...
    signal_time     TEXT NOT NULL,          -- UTC ISO когда найден сигнал

    -- Паттерн
    pattern         TEXT NOT NULL,          -- "Симметричный треугольник", "Флаг" ...
    direction       TEXT NOT NULL,          -- "bull" | "bear"
    impulse_pct     REAL,                   -- % импульса до консолидации
    compression_pct REAL,                   -- % сжатия диапазона
    vol_declining   INTEGER,                -- 1=объём падал во время консолидации

    -- Ключевые уровни на момент сигнала
    price_at_signal REAL NOT NULL,          -- цена в момент сигнала
    resistance      REAL,                   -- уровень сопротивления
    support         REAL,                   -- уровень поддержки
    target          REAL,                   -- расчётная цель
    stop_level      REAL,                   -- расчётный стоп

    -- Индикаторы
    rsi             REAL,                   -- RSI в момент сигнала
    volume_ratio    REAL,                   -- объём / средний объём

    -- Оценка
    score           REAL,                   -- итоговый score (0-5)
    ai_filter_score REAL DEFAULT NULL,      -- оценка AI-фильтра (0-10), NULL если не прогнали

    -- Статус
    status          TEXT DEFAULT 'new',
    -- new       = только найден, ещё не обработан
    -- filtered  = прошёл AI-фильтр, ожидает исполнения
    -- rejected  = отклонён AI-фильтром
    -- traded    = создана сделка
    -- expired   = паттерн устарел (цена ушла без пробоя)

    -- Мета
    params_version  INTEGER DEFAULT 1,      -- какая версия параметров сканера нашла этот сигнал
    raw_json        TEXT                    -- полный JSON от сканера (для отладки)
);

CREATE INDEX IF NOT EXISTS idx_signals_symbol    ON signals(symbol);
CREATE INDEX IF NOT EXISTS idx_signals_time      ON signals(signal_time);
CREATE INDEX IF NOT EXISTS idx_signals_status    ON signals(status);
CREATE INDEX IF NOT EXISTS idx_signals_pattern   ON signals(pattern);


-- ══════════════════════════════════════════════
--  TRADES — сделки (открытые и закрытые)
--  Одна запись = одна позиция
-- ══════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS trades (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    signal_id       INTEGER REFERENCES signals(id),

    -- Идентификация
    symbol          TEXT NOT NULL,
    timeframe       TEXT NOT NULL,
    direction       TEXT NOT NULL,          -- "long" | "short"

    -- Параметры входа
    entry_time      TEXT NOT NULL,          -- UTC ISO время входа
    entry_price     REAL NOT NULL,          -- цена входа
    position_size   REAL DEFAULT 1.0,       -- размер позиции (в USDT или монетах)
    stop_loss       REAL NOT NULL,          -- стоп-лосс
    take_profit     REAL NOT NULL,          -- тейк-профит
    rr_planned      REAL,                   -- плановый RR = (TP-entry)/(entry-SL)

    -- Параметры выхода
    exit_time       TEXT DEFAULT NULL,      -- UTC ISO время выхода
    exit_price      REAL DEFAULT NULL,      -- цена выхода
    exit_reason     TEXT DEFAULT NULL,
    -- stop_hit    = выбило по стопу
    -- target_hit  = достигла цели
    -- manual      = ручной выход
    -- expired     = истёк таймаут (N свечей)
    -- trailing    = трейлинг стоп

    -- Результат
    pnl_pct         REAL DEFAULT NULL,      -- P&L в % от входа
    pnl_r           REAL DEFAULT NULL,      -- P&L в единицах R (1R = риск на сделку)
    max_profit_pct  REAL DEFAULT NULL,      -- максимальный плавающий профит (для анализа)
    max_drawdown_pct REAL DEFAULT NULL,     -- максимальная плавающая просадка

    -- Статус
    status          TEXT DEFAULT 'open',
    -- open    = позиция открыта
    -- closed  = закрыта
    -- paper   = бумажная (симуляция)

    -- Мета
    is_paper        INTEGER DEFAULT 1,      -- 1=бумажная, 0=реальная
    notes           TEXT DEFAULT NULL,      -- любые заметки
    candles_held    INTEGER DEFAULT NULL    -- сколько свечей держали позицию
);

CREATE INDEX IF NOT EXISTS idx_trades_symbol    ON trades(symbol);
CREATE INDEX IF NOT EXISTS idx_trades_entry     ON trades(entry_time);
CREATE INDEX IF NOT EXISTS idx_trades_status    ON trades(status);
CREATE INDEX IF NOT EXISTS idx_trades_signal    ON trades(signal_id);


-- ══════════════════════════════════════════════
--  RESULTS — итоги закрытых сделок
--  Детальный разбор каждой закрытой позиции
-- ══════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS results (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    trade_id        INTEGER UNIQUE REFERENCES trades(id),
    signal_id       INTEGER REFERENCES signals(id),

    -- Копия ключевых полей для быстрых запросов
    symbol          TEXT NOT NULL,
    timeframe       TEXT NOT NULL,
    pattern         TEXT NOT NULL,
    direction       TEXT NOT NULL,
    entry_time      TEXT NOT NULL,
    exit_time       TEXT NOT NULL,

    -- Исход
    outcome         TEXT NOT NULL,
    -- win      = достигли цели
    -- loss     = выбило стоп
    -- breakeven = вышли в ноль
    -- partial  = частичная фиксация

    pnl_pct         REAL NOT NULL,          -- итоговый P&L %
    pnl_r           REAL NOT NULL,          -- итоговый P&L в R
    rr_planned      REAL,                   -- плановый RR
    rr_actual       REAL,                   -- фактический RR

    candles_to_exit INTEGER,                -- сколько свечей до выхода

    -- Контекст сигнала (для анализа)
    rsi_at_signal   REAL,
    volume_ratio    REAL,
    impulse_pct     REAL,
    compression_pct REAL,
    score           REAL,
    ai_filter_score REAL,

    -- Конфликт RSI с направлением?
    rsi_conflict    INTEGER DEFAULT 0,      -- 1 = RSI противоречил направлению
    market_trend    TEXT DEFAULT NULL,      -- "bull" | "bear" | "sideways" на момент сигнала

    -- Параметры с которыми торговали
    params_version  INTEGER DEFAULT 1,

    created_at      TEXT DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_results_pattern   ON results(pattern);
CREATE INDEX IF NOT EXISTS idx_results_outcome   ON results(outcome);
CREATE INDEX IF NOT EXISTS idx_results_timeframe ON results(timeframe);
CREATE INDEX IF NOT EXISTS idx_results_time      ON results(entry_time);


-- ══════════════════════════════════════════════
--  PARAMS_HISTORY — история параметров сканера
--  Каждый раз когда оптимизатор меняет параметры
--  — записываем новую строку. Так можно откатиться.
-- ══════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS params_history (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    version         INTEGER UNIQUE NOT NULL,    -- номер версии (1, 2, 3...)

    -- Параметры сканера
    resistance_period   INTEGER,    -- период уровня сопротивления (свечей)
    breakout_pct        REAL,       -- % выше уровня для пробоя
    volume_multiplier   REAL,       -- объём > среднего в X раз
    volume_avg_period   INTEGER,    -- период среднего объёма
    rsi_period          INTEGER,    -- период RSI
    rsi_overbought      REAL,       -- макс RSI для входа
    impulse_min_pct     REAL,       -- мин % импульса
    compression_min_pct REAL,       -- мин % сжатия диапазона
    consol_window_min   INTEGER,    -- мин окно консолидации (свечей)
    consol_window_max   INTEGER,    -- макс окно консолидации

    -- Почему изменили
    changed_at      TEXT DEFAULT (datetime('now')),
    changed_reason  TEXT,           -- "optimizer_run", "manual", "backtest"
    based_on_trades INTEGER,        -- на скольких сделках основан этот апдейт

    -- Метрики которые были ДО изменения (для сравнения)
    prev_winrate    REAL,           -- winrate до
    prev_avg_rr     REAL,           -- средний RR до
    prev_total_r    REAL,           -- суммарный R до

    -- Ожидаемые метрики ПОСЛЕ (прогноз оптимизатора)
    expected_winrate    REAL,
    expected_avg_rr     REAL,

    -- Полный JSON параметров
    params_json     TEXT NOT NULL,  -- весь конфиг одним JSON-объектом
    is_active       INTEGER DEFAULT 0   -- 1 = текущая активная версия
);


-- ══════════════════════════════════════════════
--  DAILY_STATS — дневная сводка (заполняется раз в сутки)
-- ══════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS daily_stats (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    date            TEXT UNIQUE NOT NULL,   -- YYYY-MM-DD

    -- Сигналы
    signals_found   INTEGER DEFAULT 0,
    signals_filtered INTEGER DEFAULT 0,     -- прошли AI-фильтр
    signals_rejected INTEGER DEFAULT 0,     -- отклонены фильтром

    -- Сделки
    trades_opened   INTEGER DEFAULT 0,
    trades_closed   INTEGER DEFAULT 0,
    wins            INTEGER DEFAULT 0,
    losses          INTEGER DEFAULT 0,
    breakevens      INTEGER DEFAULT 0,

    -- P&L
    total_pnl_pct   REAL DEFAULT 0,
    total_pnl_r     REAL DEFAULT 0,
    best_trade_r    REAL DEFAULT NULL,
    worst_trade_r   REAL DEFAULT NULL,

    -- Метрики
    winrate         REAL DEFAULT NULL,      -- % побед
    avg_rr          REAL DEFAULT NULL,      -- средний RR за день
    profit_factor   REAL DEFAULT NULL,      -- сумма выигрышей / сумма проигрышей

    -- Рыночный контекст
    btc_day_pct     REAL DEFAULT NULL,      -- % изменения BTC за день
    market_condition TEXT DEFAULT NULL,     -- "trending" | "ranging" | "volatile"

    params_version  INTEGER DEFAULT 1,      -- какая версия параметров работала
    notes           TEXT DEFAULT NULL
);
"""


# ─────────────────────────────────────────────
#  КЛАСС DB — все операции с базой
# ─────────────────────────────────────────────

class DB:
    """
    Менеджер базы данных торговой системы.

    Пример:
        db = DB()

        # Записать сигнал от сканера
        sid = db.add_signal(symbol="BTCUSDT", timeframe="5m", ...)

        # Открыть сделку по сигналу
        tid = db.open_trade(signal_id=sid, entry_price=79000, ...)

        # Закрыть сделку
        db.close_trade(trade_id=tid, exit_price=82000, exit_reason="target_hit")

        # Статистика
        print(db.get_stats())
        print(db.get_pattern_stats())
    """

    def __init__(self, path: str | Path = DB_PATH):
        self.path = Path(path)
        self.conn = sqlite3.connect(self.path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row          # dict-like доступ к строкам
        self.conn.execute("PRAGMA journal_mode=WAL")  # лучше для частых записей
        self.conn.execute("PRAGMA foreign_keys=ON")
        self._init_schema()

    def _init_schema(self):
        self.conn.executescript(SCHEMA)
        self.conn.commit()

        # Создаём начальную версию параметров если её нет
        row = self.conn.execute(
            "SELECT COUNT(*) FROM params_history"
        ).fetchone()[0]
        if row == 0:
            self.save_params(
                params={
                    "resistance_period":   20,
                    "breakout_pct":        0.002,
                    "volume_multiplier":   1.3,
                    "volume_avg_period":   20,
                    "rsi_period":          14,
                    "rsi_overbought":      72,
                    "impulse_min_pct":     5.0,
                    "compression_min_pct": 15.0,
                    "consol_window_min":   15,
                    "consol_window_max":   30,
                },
                reason="initial",
            )

    # ── SIGNALS ─────────────────────────────

    def add_signal(self, symbol: str, timeframe: str, pattern: str,
                   direction: str, price: float, **kwargs) -> int:
        """Добавить сигнал от сканера. Возвращает id."""
        params_ver = self._active_params_version()
        raw = kwargs.pop("raw_json", None)
        if raw and not isinstance(raw, str):
            raw = json.dumps(raw, ensure_ascii=False)

        cur = self.conn.execute("""
            INSERT INTO signals
              (symbol, timeframe, pattern, direction, price_at_signal,
               signal_time, params_version, raw_json,
               resistance, support, target, stop_level,
               rsi, volume_ratio, score, ai_filter_score,
               impulse_pct, compression_pct, vol_declining)
            VALUES
              (?,?,?,?,?, datetime('now'),?,?,
               ?,?,?,?,
               ?,?,?,?,
               ?,?,?)
        """, (
            symbol, timeframe, pattern, direction, price,
            params_ver, raw,
            kwargs.get("resistance"), kwargs.get("support"),
            kwargs.get("target"), kwargs.get("stop_level"),
            kwargs.get("rsi"), kwargs.get("volume_ratio"),
            kwargs.get("score"), kwargs.get("ai_filter_score"),
            kwargs.get("impulse_pct"), kwargs.get("compression_pct"),
            int(bool(kwargs.get("vol_declining", False))),
        ))
        self.conn.commit()
        return cur.lastrowid

    def update_signal_status(self, signal_id: int, status: str,
                              ai_score: float | None = None):
        """Обновить статус сигнала (filtered / rejected / traded / expired)."""
        if ai_score is not None:
            self.conn.execute(
                "UPDATE signals SET status=?, ai_filter_score=? WHERE id=?",
                (status, ai_score, signal_id)
            )
        else:
            self.conn.execute(
                "UPDATE signals SET status=? WHERE id=?",
                (status, signal_id)
            )
        self.conn.commit()

    def get_pending_signals(self) -> list[dict]:
        """Сигналы ожидающие обработки (новые или прошедшие фильтр)."""
        rows = self.conn.execute("""
            SELECT * FROM signals
            WHERE status IN ('new', 'filtered')
            ORDER BY signal_time DESC
        """).fetchall()
        return [dict(r) for r in rows]

    # ── TRADES ──────────────────────────────

    def open_trade(self, signal_id: int, symbol: str, timeframe: str,
                   direction: str, entry_price: float,
                   stop_loss: float, take_profit: float,
                   position_size: float = 1.0,
                   is_paper: bool = True) -> int:
        """Открыть сделку. Возвращает id."""
        rr = abs(take_profit - entry_price) / abs(entry_price - stop_loss) \
             if abs(entry_price - stop_loss) > 0 else None

        cur = self.conn.execute("""
            INSERT INTO trades
              (signal_id, symbol, timeframe, direction,
               entry_time, entry_price, position_size,
               stop_loss, take_profit, rr_planned,
               status, is_paper)
            VALUES
              (?,?,?,?,  datetime('now'),?,?,  ?,?,?,  ?,?)
        """, (
            signal_id, symbol, timeframe, direction,
            entry_price, position_size,
            stop_loss, take_profit, round(rr, 2) if rr else None,
            "paper" if is_paper else "open",
            int(is_paper),
        ))
        self.conn.commit()

        # Обновляем статус сигнала
        self.update_signal_status(signal_id, "traded")
        return cur.lastrowid

    def close_trade(self, trade_id: int, exit_price: float,
                    exit_reason: str, candles_held: int | None = None,
                    max_profit_pct: float | None = None,
                    max_drawdown_pct: float | None = None):
        """
        Закрыть сделку и автоматически записать результат в таблицу results.
        exit_reason: "stop_hit" | "target_hit" | "manual" | "expired" | "trailing"
        """
        trade = self.conn.execute(
            "SELECT * FROM trades WHERE id=?", (trade_id,)
        ).fetchone()
        if not trade:
            raise ValueError(f"Сделка {trade_id} не найдена")
        if trade["status"] == "closed":
            return  # уже закрыта

        trade = dict(trade)
        ep    = trade["entry_price"]
        sign  = 1 if trade["direction"] == "long" else -1
        pnl_pct = ((exit_price - ep) / ep) * sign * 100
        risk    = abs(ep - trade["stop_loss"])
        pnl_r   = (pnl_pct / 100 * ep / risk) if risk > 0 else 0

        # Определяем исход
        if exit_reason == "target_hit":
            outcome = "win"
        elif exit_reason == "stop_hit":
            outcome = "loss"
        elif abs(pnl_pct) < 0.1:
            outcome = "breakeven"
        else:
            outcome = "win" if pnl_pct > 0 else "loss"

        # Закрываем сделку
        self.conn.execute("""
            UPDATE trades SET
              exit_time       = datetime('now'),
              exit_price      = ?,
              exit_reason     = ?,
              pnl_pct         = ?,
              pnl_r           = ?,
              max_profit_pct  = ?,
              max_drawdown_pct= ?,
              candles_held    = ?,
              status          = 'closed'
            WHERE id = ?
        """, (
            exit_price, exit_reason,
            round(pnl_pct, 4), round(pnl_r, 4),
            max_profit_pct, max_drawdown_pct,
            candles_held, trade_id,
        ))

        # Достаём данные сигнала для results
        sig = {}
        if trade["signal_id"]:
            s = self.conn.execute(
                "SELECT * FROM signals WHERE id=?", (trade["signal_id"],)
            ).fetchone()
            if s:
                sig = dict(s)

        rr_actual = pnl_r if outcome == "win" else -abs(pnl_r)
        rsi_conflict = 0
        if sig.get("rsi"):
            rsi = sig["rsi"]
            if trade["direction"] == "long" and rsi > 65:
                rsi_conflict = 1
            elif trade["direction"] == "short" and rsi < 35:
                rsi_conflict = 1

        self.conn.execute("""
            INSERT OR IGNORE INTO results
              (trade_id, signal_id, symbol, timeframe, pattern, direction,
               entry_time, exit_time, outcome,
               pnl_pct, pnl_r, rr_planned, rr_actual,
               candles_to_exit,
               rsi_at_signal, volume_ratio, impulse_pct, compression_pct,
               score, ai_filter_score, rsi_conflict, params_version)
            VALUES
              (?,?,?,?,?,?,  ?,datetime('now'),?,  ?,?,?,?,  ?,  ?,?,?,?,  ?,?,?,?)
        """, (
            trade_id, trade.get("signal_id"),
            trade["symbol"], trade["timeframe"],
            sig.get("pattern", "unknown"), trade["direction"],
            trade["entry_time"], outcome,
            round(pnl_pct, 4), round(pnl_r, 4),
            trade.get("rr_planned"), round(rr_actual, 4),
            candles_held,
            sig.get("rsi"), sig.get("volume_ratio"),
            sig.get("impulse_pct"), sig.get("compression_pct"),
            sig.get("score"), sig.get("ai_filter_score"),
            rsi_conflict, self._active_params_version(),
        ))
        self.conn.commit()

    # ── PARAMS ──────────────────────────────

    def save_params(self, params: dict, reason: str = "manual",
                    based_on_trades: int = 0,
                    prev_stats: dict | None = None,
                    expected: dict | None = None) -> int:
        """Сохранить новую версию параметров и сделать её активной."""
        # Деактивируем старую
        self.conn.execute("UPDATE params_history SET is_active=0")

        # Новый номер версии
        row = self.conn.execute(
            "SELECT COALESCE(MAX(version),0)+1 FROM params_history"
        ).fetchone()[0]
        version = row

        prev = prev_stats or {}
        exp  = expected or {}

        self.conn.execute("""
            INSERT INTO params_history
              (version, resistance_period, breakout_pct, volume_multiplier,
               volume_avg_period, rsi_period, rsi_overbought,
               impulse_min_pct, compression_min_pct,
               consol_window_min, consol_window_max,
               changed_reason, based_on_trades,
               prev_winrate, prev_avg_rr, prev_total_r,
               expected_winrate, expected_avg_rr,
               params_json, is_active)
            VALUES (?,?,?,?,  ?,?,?,  ?,?,  ?,?,  ?,?,  ?,?,?,  ?,?,  ?,1)
        """, (
            version,
            params.get("resistance_period"),
            params.get("breakout_pct"),
            params.get("volume_multiplier"),
            params.get("volume_avg_period"),
            params.get("rsi_period"),
            params.get("rsi_overbought"),
            params.get("impulse_min_pct"),
            params.get("compression_min_pct"),
            params.get("consol_window_min"),
            params.get("consol_window_max"),
            reason, based_on_trades,
            prev.get("winrate"), prev.get("avg_rr"), prev.get("total_r"),
            exp.get("winrate"), exp.get("avg_rr"),
            json.dumps(params, ensure_ascii=False),
        ))
        self.conn.commit()
        return version

    def get_active_params(self) -> dict:
        """Получить текущие активные параметры."""
        row = self.conn.execute(
            "SELECT params_json FROM params_history WHERE is_active=1"
        ).fetchone()
        if row:
            return json.loads(row[0])
        return {}

    def _active_params_version(self) -> int:
        row = self.conn.execute(
            "SELECT version FROM params_history WHERE is_active=1"
        ).fetchone()
        return row[0] if row else 1

    # ── СТАТИСТИКА ───────────────────────────

    def get_stats(self, last_n: int | None = None) -> dict:
        """
        Общая статистика по закрытым сделкам.
        last_n — только последние N сделок (None = все).
        """
        limit = f"ORDER BY exit_time DESC LIMIT {last_n}" if last_n else ""
        rows = self.conn.execute(f"""
            SELECT outcome, pnl_r, rr_planned, rr_actual, pnl_pct
            FROM results {limit}
        """).fetchall()

        if not rows:
            return {"total": 0, "message": "Сделок пока нет"}

        total   = len(rows)
        wins    = sum(1 for r in rows if r["outcome"] == "win")
        losses  = sum(1 for r in rows if r["outcome"] == "loss")
        rs      = [r["pnl_r"] for r in rows if r["pnl_r"] is not None]
        win_rs  = [r for r in rs if r > 0]
        loss_rs = [abs(r) for r in rs if r < 0]

        winrate      = wins / total * 100 if total else 0
        avg_r        = sum(rs) / len(rs) if rs else 0
        total_r      = sum(rs)
        profit_factor = sum(win_rs) / sum(loss_rs) if loss_rs else float("inf")

        return {
            "total":          total,
            "wins":           wins,
            "losses":         losses,
            "winrate_%":      round(winrate, 1),
            "avg_r":          round(avg_r, 3),
            "total_r":        round(total_r, 3),
            "profit_factor":  round(profit_factor, 2),
            "best_trade_r":   round(max(rs), 3) if rs else None,
            "worst_trade_r":  round(min(rs), 3) if rs else None,
        }

    def get_pattern_stats(self) -> list[dict]:
        """Статистика по каждому типу паттерна."""
        rows = self.conn.execute("""
            SELECT
              pattern,
              COUNT(*) AS total,
              SUM(CASE WHEN outcome='win' THEN 1 ELSE 0 END) AS wins,
              ROUND(AVG(pnl_r), 3) AS avg_r,
              ROUND(SUM(pnl_r), 3) AS total_r,
              ROUND(AVG(rsi_at_signal), 1) AS avg_rsi,
              ROUND(AVG(candles_to_exit), 1) AS avg_candles
            FROM results
            GROUP BY pattern
            ORDER BY total_r DESC
        """).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["winrate_%"] = round(d["wins"] / d["total"] * 100, 1) if d["total"] else 0
            out.append(d)
        return out

    def get_open_trades(self) -> list[dict]:
        """Все открытые/бумажные сделки."""
        rows = self.conn.execute("""
            SELECT * FROM trades
            WHERE status IN ('open','paper')
            ORDER BY entry_time DESC
        """).fetchall()
        return [dict(r) for r in rows]

    def get_params_history(self) -> list[dict]:
        """История всех версий параметров."""
        rows = self.conn.execute("""
            SELECT version, changed_at, changed_reason, based_on_trades,
                   prev_winrate, expected_winrate, is_active, params_json
            FROM params_history ORDER BY version DESC
        """).fetchall()
        return [dict(r) for r in rows]

    def update_daily_stats(self, date: str | None = None):
        """Пересчитать и сохранить дневную статистику."""
        date = date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
        r = self.conn.execute("""
            SELECT
              COUNT(*) total,
              SUM(CASE WHEN outcome='win' THEN 1 ELSE 0 END) wins,
              SUM(CASE WHEN outcome='loss' THEN 1 ELSE 0 END) losses,
              SUM(CASE WHEN outcome='breakeven' THEN 1 ELSE 0 END) be,
              ROUND(SUM(pnl_r),4) total_r,
              ROUND(AVG(pnl_r),4) avg_r,
              ROUND(MAX(pnl_r),4) best_r,
              ROUND(MIN(pnl_r),4) worst_r
            FROM results
            WHERE date(exit_time) = ?
        """, (date,)).fetchone()

        wins   = r["wins"] or 0
        total  = r["total"] or 0
        wr     = round(wins / total * 100, 1) if total else None

        sig_r  = self.conn.execute("""
            SELECT COUNT(*) total,
                   SUM(CASE WHEN status='filtered' THEN 1 ELSE 0 END) filtered,
                   SUM(CASE WHEN status='rejected' THEN 1 ELSE 0 END) rejected
            FROM signals WHERE date(signal_time)=?
        """, (date,)).fetchone()

        win_r  = self.conn.execute(
            "SELECT COALESCE(SUM(pnl_r),0) FROM results WHERE date(exit_time)=? AND pnl_r>0",
            (date,)
        ).fetchone()[0]
        loss_r = abs(self.conn.execute(
            "SELECT COALESCE(SUM(pnl_r),0) FROM results WHERE date(exit_time)=? AND pnl_r<0",
            (date,)
        ).fetchone()[0])
        pf = round(win_r / loss_r, 2) if loss_r > 0 else None

        self.conn.execute("""
            INSERT INTO daily_stats
              (date, signals_found, signals_filtered, signals_rejected,
               trades_closed, wins, losses, breakevens,
               total_pnl_r, best_trade_r, worst_trade_r,
               winrate, avg_rr, profit_factor,
               params_version)
            VALUES (?,?,?,?,  ?,?,?,?,  ?,?,?,  ?,?,?,  ?)
            ON CONFLICT(date) DO UPDATE SET
              signals_found=excluded.signals_found,
              signals_filtered=excluded.signals_filtered,
              signals_rejected=excluded.signals_rejected,
              trades_closed=excluded.trades_closed,
              wins=excluded.wins, losses=excluded.losses,
              breakevens=excluded.breakevens,
              total_pnl_r=excluded.total_pnl_r,
              best_trade_r=excluded.best_trade_r,
              worst_trade_r=excluded.worst_trade_r,
              winrate=excluded.winrate,
              avg_rr=excluded.avg_rr,
              profit_factor=excluded.profit_factor
        """, (
            date,
            sig_r["total"] or 0,
            sig_r["filtered"] or 0,
            sig_r["rejected"] or 0,
            total, wins, r["losses"] or 0, r["be"] or 0,
            r["total_r"], r["best_r"], r["worst_r"],
            wr, r["avg_r"], pf,
            self._active_params_version(),
        ))
        self.conn.commit()

    def close(self):
        self.conn.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


# ─────────────────────────────────────────────
#  ДЕМО — покажем что всё работает
# ─────────────────────────────────────────────

if __name__ == "__main__":
    import tempfile

    print("\n" + "═"*55)
    print("  ДЕМО БАЗЫ ДАННЫХ")
    print("═"*55 + "\n")

    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as f:
        tmp_path = f.name

    try:
        db = DB(tmp_path)

        # 1. Смотрим активные параметры
        params = db.get_active_params()
        print(f"  Активные параметры (v{db._active_params_version()}):")
        for k, v in params.items():
            print(f"    {k:<28} = {v}")

        # 2. Записываем несколько сигналов
        print("\n  Записываю тестовые сигналы...")
        s1 = db.add_signal("BTCUSDT", "5m", "Симметричный треугольник", "bull",
                           79500, resistance=80000, support=79000,
                           target=82000, stop_level=78500,
                           rsi=52.3, volume_ratio=1.7, score=3.8,
                           impulse_pct=12.5, compression_pct=45.0,
                           vol_declining=True)
        s2 = db.add_signal("SOLUSDT", "5m", "Флаг/Вымпел", "bull",
                           148.5, resistance=150.0, support=146.0,
                           target=156.0, stop_level=145.0,
                           rsi=61.0, volume_ratio=2.1, score=4.2,
                           impulse_pct=18.3, compression_pct=62.0,
                           vol_declining=True)
        s3 = db.add_signal("ETHUSDT", "15m", "Восходящий клин (медвежий)", "bear",
                           2350.0, resistance=2400.0, support=2300.0,
                           target=2150.0, stop_level=2420.0,
                           rsi=68.5, volume_ratio=1.4, score=2.9,
                           impulse_pct=8.2, compression_pct=38.0,
                           vol_declining=False)

        print(f"    Сигнал #{s1}: BTCUSDT bull ✓")
        print(f"    Сигнал #{s2}: SOLUSDT bull ✓")
        print(f"    Сигнал #{s3}: ETHUSDT bear ✓")

        # 3. Открываем сделки
        print("\n  Открываю бумажные сделки...")
        t1 = db.open_trade(s1, "BTCUSDT", "5m", "long",
                           entry_price=80050, stop_loss=78500,
                           take_profit=82000, is_paper=True)
        t2 = db.open_trade(s2, "SOLUSDT", "5m", "long",
                           entry_price=150.1, stop_loss=145.0,
                           take_profit=156.0, is_paper=True)
        t3 = db.open_trade(s3, "ETHUSDT", "15m", "short",
                           entry_price=2398.0, stop_loss=2420.0,
                           take_profit=2150.0, is_paper=True)

        print(f"    Сделка #{t1}: BTCUSDT long  @ 80050 → TP 82000 / SL 78500")
        print(f"    Сделка #{t2}: SOLUSDT long  @ 150.1 → TP 156.0 / SL 145.0")
        print(f"    Сделка #{t3}: ETHUSDT short @ 2398  → TP 2150  / SL 2420")

        # 4. Закрываем с разными исходами
        print("\n  Закрываю сделки (симуляция исходов)...")
        db.close_trade(t1, exit_price=82000, exit_reason="target_hit",
                       candles_held=24, max_profit_pct=2.4)
        db.close_trade(t2, exit_price=145.0, exit_reason="stop_hit",
                       candles_held=8, max_profit_pct=0.9, max_drawdown_pct=-3.4)
        db.close_trade(t3, exit_price=2155.0, exit_reason="target_hit",
                       candles_held=42, max_profit_pct=10.1)

        print(f"    #{t1} BTCUSDT: закрыт по цели  → WIN")
        print(f"    #{t2} SOLUSDT: выбило стоп      → LOSS")
        print(f"    #{t3} ETHUSDT: закрыт по цели   → WIN")

        # 5. Смотрим статистику
        stats = db.get_stats()
        print(f"\n  {'─'*45}")
        print(f"  ОБЩАЯ СТАТИСТИКА:")
        print(f"    Сделок:          {stats['total']}")
        print(f"    Побед/Потерь:    {stats['wins']} / {stats['losses']}")
        print(f"    Winrate:         {stats['winrate_%']}%")
        print(f"    Средний R:       {stats['avg_r']}")
        print(f"    Итого R:         {stats['total_r']}")
        print(f"    Profit Factor:   {stats['profit_factor']}")

        # 6. Статистика по паттернам
        pat_stats = db.get_pattern_stats()
        print(f"\n  СТАТИСТИКА ПО ПАТТЕРНАМ:")
        for p in pat_stats:
            print(f"    {p['pattern']:<35} "
                  f"WR={p['winrate_%']}%  "
                  f"avgR={p['avg_r']}  "
                  f"totalR={p['total_r']}")

        # 7. Сохраняем новую версию параметров (как будто оптимизатор что-то улучшил)
        print(f"\n  Оптимизатор обновляет параметры...")
        new_ver = db.save_params(
            params={**params, "volume_multiplier": 1.5, "rsi_overbought": 68},
            reason="optimizer_run",
            based_on_trades=3,
            prev_stats={"winrate": 66.7, "avg_rr": 1.2, "total_r": stats["total_r"]},
            expected={"winrate": 72.0, "avg_rr": 1.4},
        )
        print(f"    Новая версия параметров: v{new_ver}")
        print(f"    volume_multiplier: 1.3 → 1.5")
        print(f"    rsi_overbought:    72  → 68")

        # 8. История параметров
        history = db.get_params_history()
        print(f"\n  ИСТОРИЯ ПАРАМЕТРОВ ({len(history)} версий):")
        for h in history:
            active = " ← ACTIVE" if h["is_active"] else ""
            print(f"    v{h['version']}  [{h['changed_at'][:16]}]  "
                  f"{h['changed_reason']}{active}")

        print(f"\n{'═'*55}")
        print(f"  База данных: {tmp_path}")
        print(f"  Все таблицы созданы и работают корректно ✓")
        print(f"{'═'*55}\n")

        db.close()

    finally:
        os.unlink(tmp_path)
