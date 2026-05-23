"""
╔══════════════════════════════════════════════════════════╗
║   CLAUDE_JUDGE.PY — AI-судья сигналов через Claude API   ║
║                                                          ║
║  Что делает:                                             ║
║    • Берёт сигналы со статусом 'filtered' из БД          ║
║    • Для каждого загружает контекст: BTC тренд,          ║
║      похожие прошлые сделки, текущий RSI/объём           ║
║    • Отправляет всё в Claude API (claude-sonnet-4-20250514)║
║    • Получает структурированную оценку 0-10 + объяснение ║
║    • Обновляет ai_filter_score в signals таблице         ║
║    • Может блокировать сигналы с низким AI score         ║
║                                                          ║
║  Запуск:                                                 ║
║    python claude_judge.py                 # все новые    ║
║    python claude_judge.py --signal-id 42  # один сигнал  ║
║    python claude_judge.py --demo          # тест без БД  ║
║    python claude_judge.py --dry-run       # без записи   ║
╚══════════════════════════════════════════════════════════╝
"""

import sys
import json
import time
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

JUDGE_CFG = {
    # Claude API — ключ берётся из переменной окружения ANTHROPIC_API_KEY
    # или вставь прямо сюда (не рекомендуется для продакшена)
    "api_key":    "",           # оставь пустым — берётся из env
    "model":      "claude-sonnet-4-20250514",
    "max_tokens": 1000,

    # Пороги
    "min_score_to_trade": 6.5,  # ниже → отклонить сигнал
    "min_score_to_flag":  4.0,  # ниже → пометить как сомнительный

    # Контекст для Claude
    "similar_trades_n":   5,    # сколько похожих прошлых сделок показывать
    "btc_candles":        20,   # свечей BTC для контекста тренда

    # Пауза между запросами (rate limiting)
    "request_delay_sec":  1.0,

    # Статусы сигналов для обработки
    "process_statuses": ["filtered", "new"],

    # Логирование
    "log_file":  "judge_log.txt",
    "log_level": "INFO",
}

ANTHROPIC_API = "https://api.anthropic.com/v1/messages"
BINANCE_API   = "https://fapi.binance.com/fapi/v1"


# ─────────────────────────────────────────────
#  ЛОГИРОВАНИЕ
# ─────────────────────────────────────────────

def setup_logger(cfg: dict) -> logging.Logger:
    logger = logging.getLogger("claude_judge")
    logger.setLevel(getattr(logging, cfg["log_level"].upper(), logging.INFO))
    fmt = logging.Formatter(
        "%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    fh = logging.FileHandler(cfg["log_file"], encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)
    ch = logging.StreamHandler()
    ch.setFormatter(fmt)
    logger.addHandler(ch)
    return logger


# ─────────────────────────────────────────────
#  ПОЛУЧЕНИЕ КОНТЕКСТА
# ─────────────────────────────────────────────

def get_btc_context() -> dict:
    """Загружает текущий тренд BTC для контекста."""
    try:
        r = requests.get(
            f"{BINANCE_API}/klines",
            params={"symbol": "BTCUSDT", "interval": "1h", "limit": 24},
            timeout=10,
        )
        if r.status_code != 200:
            return {"available": False}

        candles = r.json()
        closes  = [float(c[4]) for c in candles]
        volumes = [float(c[5]) for c in candles]

        price_now   = closes[-1]
        price_6h    = closes[-6]
        price_24h   = closes[0]
        chg_6h      = (price_now - price_6h)  / price_6h  * 100
        chg_24h     = (price_now - price_24h) / price_24h * 100
        avg_vol     = sum(volumes) / len(volumes)
        last_vol    = volumes[-1]
        vol_ratio   = last_vol / avg_vol if avg_vol > 0 else 1

        # Простой тренд по EMA
        ema8  = closes[-1]
        ema21 = closes[-1]
        for i in range(len(closes) - 2, -1, -1):
            ema8  = closes[i] * (2/9)  + ema8  * (7/9)
            ema21 = closes[i] * (2/22) + ema21 * (20/22)

        trend = "bullish" if ema8 > ema21 else "bearish"
        if abs(chg_24h) < 1.0:
            trend = "sideways"

        return {
            "available":   True,
            "price":       round(price_now, 2),
            "change_6h":   round(chg_6h, 2),
            "change_24h":  round(chg_24h, 2),
            "trend":       trend,
            "vol_ratio":   round(vol_ratio, 2),
            "ema8_vs_21":  "above" if ema8 > ema21 else "below",
        }
    except Exception:
        return {"available": False}


def get_similar_trades(db: DB, signal: dict, n: int) -> list[dict]:
    """
    Находит похожие прошлые сделки из results.
    Похожесть: тот же паттерн или та же монета.
    """
    rows = db.conn.execute("""
        SELECT r.pattern, r.direction, r.outcome,
               r.pnl_r, r.rsi_at_signal, r.volume_ratio,
               r.impulse_pct, r.compression_pct,
               r.candles_to_exit, r.exit_reason,
               t.symbol, t.timeframe
        FROM results r
        LEFT JOIN trades t ON r.trade_id = t.id
        WHERE (r.pattern = ? OR t.symbol = ?)
          AND r.outcome IS NOT NULL
        ORDER BY r.exit_time DESC
        LIMIT ?
    """, (signal.get("pattern", ""), signal.get("symbol", ""), n)).fetchall()

    return [dict(r) for r in rows]


def get_recent_performance(db: DB) -> dict:
    """Общая статистика за последние 7 дней."""
    cutoff = (datetime.now(timezone.utc) - timedelta(days=7)
              ).strftime("%Y-%m-%d %H:%M:%S")
    rows = db.conn.execute("""
        SELECT outcome, pnl_r
        FROM results
        WHERE exit_time > ?
    """, (cutoff,)).fetchall()

    if not rows:
        return {"trades_7d": 0}

    total  = len(rows)
    wins   = sum(1 for r in rows if r["outcome"] == "win")
    rs     = [r["pnl_r"] for r in rows if r["pnl_r"] is not None]
    avg_r  = sum(rs) / len(rs) if rs else 0

    return {
        "trades_7d":  total,
        "winrate_7d": round(wins / total * 100, 1),
        "avg_r_7d":   round(avg_r, 3),
    }


# ─────────────────────────────────────────────
#  ПОСТРОЕНИЕ ПРОМПТА
# ─────────────────────────────────────────────

def build_prompt(signal: dict, btc: dict,
                 similar: list[dict], perf: dict) -> str:
    """
    Строит детальный промпт для Claude.
    Чем больше контекста — тем точнее оценка.
    """

    # Блок: текущий сигнал
    direction_text = "LONG (ожидаем рост)" if signal["direction"] in ("bull","long") else "SHORT (ожидаем падение)"
    rsi_comment = ""
    rsi = signal.get("rsi", 50)
    if signal["direction"] in ("bull","long"):
        if rsi > 65: rsi_comment = " ⚠️ ПЕРЕКУПЛЕН для лонга"
        elif rsi < 45: rsi_comment = " ✅ хорошо для лонга"
    else:
        if rsi < 35: rsi_comment = " ⚠️ ПЕРЕПРОДАН для шорта"
        elif rsi > 55: rsi_comment = " ✅ хорошо для шорта"

    signal_block = f"""
АНАЛИЗИРУЕМЫЙ СИГНАЛ:
  Монета:          {signal.get('symbol', '?')}
  Таймфрейм:       {signal.get('timeframe', '?')}
  Направление:     {direction_text}
  Паттерн:         {signal.get('pattern', '?')}
  Цена входа:      {signal.get('price_at_signal', '?')}
  Уровень R:       {signal.get('resistance', '?')}
  Уровень S:       {signal.get('support', '?')}
  Цель (TP):       {signal.get('target', '?')}
  Стоп (SL):       {signal.get('stop_level', '?')}
  RSI:             {rsi}{rsi_comment}
  Объём/средний:   {signal.get('volume_ratio', '?')}x
  Импульс до кон.: {signal.get('impulse_pct', '?')}%
  Сжатие диапаз.:  {signal.get('compression_pct', '?')}%
  Объём падал:     {'да ✅' if signal.get('vol_declining') else 'нет'}
  Базовый score:   {signal.get('score', '?')}/5
  AI-filter score: {signal.get('ai_filter_score', 'не проверялся')}
"""

    # Блок: BTC контекст
    if btc.get("available"):
        btc_block = f"""
КОНТЕКСТ РЫНКА (BTC):
  Цена BTC:        ${btc['price']:,}
  Изменение 6ч:    {btc['change_6h']:+.2f}%
  Изменение 24ч:   {btc['change_24h']:+.2f}%
  Тренд (EMA):     {btc['trend']}
  EMA8 vs EMA21:   {btc['ema8_vs_21']}
  Объём vs среднее:{btc['vol_ratio']}x
"""
    else:
        btc_block = "\nКОНТЕКСТ РЫНКА: данные недоступны\n"

    # Блок: похожие прошлые сделки
    if similar:
        sim_lines = []
        for s in similar:
            outcome_icon = "✅" if s["outcome"] == "win" else "❌"
            sim_lines.append(
                f"  {outcome_icon} {s.get('symbol','?')} {s.get('timeframe','?')} "
                f"{s['pattern']} | RSI={s.get('rsi_at_signal','?')} "
                f"vol={s.get('volume_ratio','?')}x | "
                f"P&L={s['pnl_r']:+.2f}R | выход: {s.get('exit_reason','?')}"
            )
        similar_block = f"\nПОХОЖИЕ ПРОШЛЫЕ СДЕЛКИ ({len(similar)}):\n" + "\n".join(sim_lines) + "\n"
    else:
        similar_block = "\nПОХОЖИЕ ПРОШЛЫЕ СДЕЛКИ: нет данных (система только начала работу)\n"

    # Блок: общая производительность
    if perf.get("trades_7d", 0) > 0:
        perf_block = f"""
ПРОИЗВОДИТЕЛЬНОСТЬ СИСТЕМЫ (7 дней):
  Сделок:    {perf['trades_7d']}
  Winrate:   {perf['winrate_7d']}%
  Avg R:     {perf['avg_r_7d']}
"""
    else:
        perf_block = "\nПРОИЗВОДИТЕЛЬНОСТЬ: сделок пока нет\n"

    # Инструкция для Claude
    instruction = """
ЗАДАЧА:
Ты — опытный трейдер-аналитик криптовалют. Оцени качество торгового сигнала.

Проанализируй:
1. Согласованность RSI с направлением сделки
2. Качество паттерна (тип + сила импульса + сжатие)
3. Объём (подтверждает ли пробой?)
4. Рыночный контекст BTC (помогает или мешает?)
5. Исторические результаты похожих сигналов
6. Соотношение риск/прибыль (RR)

Ответь СТРОГО в этом JSON формате (только JSON, никакого текста до или после):
{
  "score": <число от 0 до 10>,
  "verdict": "<STRONG_BUY|BUY|NEUTRAL|SKIP|STRONG_SKIP>",
  "confidence": "<HIGH|MEDIUM|LOW>",
  "summary": "<одно предложение итог>",
  "pros": ["<плюс 1>", "<плюс 2>", "<плюс 3>"],
  "cons": ["<минус 1>", "<минус 2>"],
  "risk_note": "<заметка о рисках если есть, иначе null>",
  "suggested_action": "<войти|пропустить|подождать подтверждения>"
}

Будь конкретным и честным. Если сигнал слабый — скажи об этом.
Скоры: 8-10=отличный, 6-7=хороший, 4-5=сомнительный, 0-3=плохой.
"""

    return instruction + signal_block + btc_block + similar_block + perf_block


# ─────────────────────────────────────────────
#  ВЫЗОВ CLAUDE API
# ─────────────────────────────────────────────

def call_claude(prompt: str, cfg: dict) -> dict | None:
    """
    Отправляет промпт в Claude API.
    Возвращает распарсенный JSON ответ или None при ошибке.
    """
    import os
    api_key = cfg.get("api_key") or os.environ.get("ANTHROPIC_API_KEY", "")

    if not api_key:
        raise ValueError(
            "API ключ не найден!\n"
            "Вариант 1: set ANTHROPIC_API_KEY=your_key_here  (Windows)\n"
            "Вариант 2: вставь ключ в JUDGE_CFG['api_key'] в claude_judge.py\n"
            "Ключ получи на: https://console.anthropic.com/settings/keys"
        )

    headers = {
        "x-api-key":         api_key,
        "anthropic-version": "2023-06-01",
        "content-type":      "application/json",
    }
    body = {
        "model":      cfg["model"],
        "max_tokens": cfg["max_tokens"],
        "messages":   [{"role": "user", "content": prompt}],
    }

    try:
        r = requests.post(ANTHROPIC_API, headers=headers,
                          json=body, timeout=30)

        if r.status_code == 401:
            raise ValueError("Неверный API ключ. Проверь ключ на console.anthropic.com")
        if r.status_code == 429:
            raise RuntimeError("Rate limit — подожди минуту и попробуй снова")
        if r.status_code != 200:
            raise RuntimeError(f"API ошибка {r.status_code}: {r.text[:200]}")

        data     = r.json()
        raw_text = data["content"][0]["text"].strip()

        # Чистим возможные markdown-обёртки
        if raw_text.startswith("```"):
            raw_text = raw_text.split("```")[1]
            if raw_text.startswith("json"):
                raw_text = raw_text[4:]
        raw_text = raw_text.strip()

        return json.loads(raw_text)

    except json.JSONDecodeError as e:
        raise RuntimeError(f"Claude вернул не JSON: {e}\nОтвет: {raw_text[:300]}")


# ─────────────────────────────────────────────
#  ОБРАБОТКА ОДНОГО СИГНАЛА
# ─────────────────────────────────────────────

class JudgeResult:
    """Результат оценки одного сигнала."""

    def __init__(self, signal: dict, raw: dict,
                 btc: dict, similar: list, cfg: dict):
        self.signal   = signal
        self.raw      = raw
        self.btc      = btc
        self.similar  = similar
        self.cfg      = cfg

        self.score     = float(raw.get("score", 0))
        self.verdict   = raw.get("verdict", "NEUTRAL")
        self.confidence= raw.get("confidence", "LOW")
        self.summary   = raw.get("summary", "")
        self.pros      = raw.get("pros", [])
        self.cons      = raw.get("cons", [])
        self.risk_note = raw.get("risk_note")
        self.action    = raw.get("suggested_action", "пропустить")

        self.passed = self.score >= cfg["min_score_to_trade"]
        self.flagged = (not self.passed and
                        self.score >= cfg["min_score_to_flag"])

    def log_line(self) -> str:
        """Однострочная сводка для лога."""
        icon   = "✅" if self.passed else ("⚠️ " if self.flagged else "❌")
        symbol = self.signal.get("symbol", "?")
        tf     = self.signal.get("timeframe", "?")
        pat    = self.signal.get("pattern", "")[:25]
        return (f"{icon} {symbol:<14} {tf:<5}  "
                f"score={self.score:.1f}/10  "
                f"[{self.verdict}]  {self.confidence}  "
                f"→ {self.action}  |  {self.summary[:60]}")

    def full_report(self) -> str:
        """Полный отчёт для консоли."""
        lines = [
            f"\n{'─'*60}",
            f"  {self.signal.get('symbol')} {self.signal.get('timeframe')}  "
            f"{'↑ LONG' if self.signal.get('direction') in ('bull','long') else '↓ SHORT'}",
            f"  Паттерн: {self.signal.get('pattern')}",
            f"{'─'*60}",
            f"  Score:      {self.score:.1f}/10  [{self.verdict}]  ({self.confidence} confidence)",
            f"  Итог:       {self.summary}",
            f"  Действие:   {self.action}",
        ]
        if self.pros:
            lines.append(f"\n  Плюсы:")
            for p in self.pros:
                lines.append(f"    ✅ {p}")
        if self.cons:
            lines.append(f"\n  Минусы:")
            for c in self.cons:
                lines.append(f"    ⚠️  {c}")
        if self.risk_note:
            lines.append(f"\n  ⚡ Риск: {self.risk_note}")
        if self.btc.get("available"):
            lines.append(
                f"\n  BTC контекст: {self.btc['trend']}  "
                f"{self.btc['change_24h']:+.1f}%/24ч"
            )
        if self.similar:
            wins   = sum(1 for s in self.similar if s.get("outcome") == "win")
            avg_r  = sum(s.get("pnl_r", 0) for s in self.similar) / len(self.similar)
            lines.append(
                f"  Похожих сделок: {len(self.similar)}  "
                f"WR={wins/len(self.similar)*100:.0f}%  "
                f"avgR={avg_r:+.2f}"
            )
        lines.append(f"{'─'*60}")
        return "\n".join(lines)


def judge_signal(signal: dict, db: DB,
                 cfg: dict = JUDGE_CFG) -> JudgeResult:
    """
    Оценивает один сигнал через Claude API.
    Загружает контекст, строит промпт, вызывает API.
    """
    btc     = get_btc_context()
    similar = get_similar_trades(db, signal, cfg["similar_trades_n"])
    perf    = get_recent_performance(db)
    prompt  = build_prompt(signal, btc, similar, perf)
    raw     = call_claude(prompt, cfg)
    return JudgeResult(signal, raw, btc, similar, cfg)


# ─────────────────────────────────────────────
#  ПАКЕТНАЯ ОБРАБОТКА
# ─────────────────────────────────────────────

def run_judge(db: DB, logger: logging.Logger,
              cfg: dict = JUDGE_CFG,
              dry_run: bool = False,
              signal_id: int | None = None) -> dict:
    """
    Обрабатывает все подходящие сигналы из БД.
    dry_run=True — не записывает результаты в БД.
    signal_id — обработать только конкретный сигнал.
    """
    # Загружаем сигналы
    if signal_id:
        rows = db.conn.execute(
            "SELECT * FROM signals WHERE id=?", (signal_id,)
        ).fetchall()
    else:
        placeholders = ",".join("?" * len(cfg["process_statuses"]))
        rows = db.conn.execute(
            f"SELECT * FROM signals WHERE status IN ({placeholders}) "
            f"AND ai_filter_score IS NULL "
            f"ORDER BY score DESC",
            cfg["process_statuses"],
        ).fetchall()

    if not rows:
        logger.info("Claude Judge: нет сигналов для оценки")
        return {"processed": 0, "passed": 0, "rejected": 0, "errors": 0}

    logger.info(f"Claude Judge: обрабатываю {len(rows)} сигналов")
    logger.info(f"Модель: {cfg['model']}  |  Порог: {cfg['min_score_to_trade']}/10")

    stats = {"processed": 0, "passed": 0, "rejected": 0,
             "errors": 0, "results": []}

    for row in rows:
        signal = dict(row)
        sym    = signal.get("symbol", "?")
        tf     = signal.get("timeframe", "?")

        try:
            logger.info(f"  Оцениваю {sym} {tf} [{signal.get('pattern','')}]...")
            result = judge_signal(signal, db, cfg)

            logger.info(f"  {result.log_line()}")

            if not dry_run:
                # Обновляем ai_filter_score в БД
                new_status = "filtered" if result.passed else "rejected"
                db.conn.execute("""
                    UPDATE signals
                    SET ai_filter_score = ?,
                        status = ?,
                        raw_json = json_patch(
                            COALESCE(raw_json, '{}'),
                            json_object(
                                'claude_verdict', ?,
                                'claude_summary', ?,
                                'claude_action',  ?,
                                'claude_pros',    ?,
                                'claude_cons',    ?
                            )
                        )
                    WHERE id = ?
                """, (
                    result.score,
                    new_status,
                    result.verdict,
                    result.summary,
                    result.action,
                    json.dumps(result.pros, ensure_ascii=False),
                    json.dumps(result.cons, ensure_ascii=False),
                    signal["id"],
                ))
                db.conn.commit()

            stats["processed"] += 1
            stats["results"].append(result)
            if result.passed:
                stats["passed"] += 1
            else:
                stats["rejected"] += 1

            # Пауза между запросами
            time.sleep(cfg["request_delay_sec"])

        except ValueError as e:
            # Ошибка конфига (нет ключа) — останавливаем всё
            logger.error(f"  ОШИБКА КОНФИГА: {e}")
            break
        except Exception as e:
            stats["errors"] += 1
            logger.error(f"  Ошибка для {sym}: {e}")

    total = stats["processed"]
    if total > 0:
        pass_rate = stats["passed"] / total * 100
        logger.info(
            f"Claude Judge завершён: {total} оценено  "
            f"✅ {stats['passed']} прошли  "
            f"❌ {stats['rejected']} отклонены  "
            f"({pass_rate:.0f}% pass rate)  "
            f"⚠️ {stats['errors']} ошибок"
        )

    return stats


# ─────────────────────────────────────────────
#  ИНТЕГРАЦИЯ С MAIN.PY
# ─────────────────────────────────────────────

def integrate_with_main():
    """
    Как подключить claude_judge к main.py.

    В main.py в методе job_scan_and_filter добавь после ai_filter:

        # Импорт в начале файла:
        from claude_judge import run_judge, JUDGE_CFG

        # После run_filter(...):
        if self.cfg.get("use_claude_judge", False):
            judge_stats = run_judge(
                db      = self.db,
                logger  = logging.getLogger("claude_judge"),
                cfg     = JUDGE_CFG,
            )
            self.logger.info(
                f"Claude Judge: {judge_stats['passed']} прошли финальный AI-фильтр"
            )

    В SYSTEM_CFG добавь:
        "use_claude_judge": True,

    Также установи переменную окружения:
        Windows: set ANTHROPIC_API_KEY=your_key
        Mac/Linux: export ANTHROPIC_API_KEY=your_key
    """
    pass


# ─────────────────────────────────────────────
#  ДЕМО (без реального API)
# ─────────────────────────────────────────────

def run_demo():
    """Показывает как выглядит промпт и ответ без вызова API."""
    print("\n" + "═"*60)
    print("  ДЕМО CLAUDE JUDGE")
    print("  (показывает промпт — не вызывает API)")
    print("═"*60)

    signal = {
        "id": 1, "symbol": "BTCUSDT", "timeframe": "5m",
        "direction": "bull", "pattern": "Флаг/Вымпел",
        "price_at_signal": 79500.0,
        "resistance": 80000.0, "support": 79000.0,
        "target": 82000.0, "stop_level": 78500.0,
        "rsi": 52.3, "volume_ratio": 1.8, "score": 3.8,
        "impulse_pct": 14.5, "compression_pct": 52.0,
        "vol_declining": True, "ai_filter_score": 7.2,
    }

    btc = {
        "available": True, "price": 79500,
        "change_6h": 1.2, "change_24h": 3.8,
        "trend": "bullish", "ema8_vs_21": "above",
        "vol_ratio": 1.4,
    }

    similar = [
        {"symbol":"BTCUSDT","timeframe":"5m","pattern":"Флаг/Вымпел",
         "direction":"long","outcome":"win","pnl_r":1.85,
         "rsi_at_signal":54,"volume_ratio":1.9,
         "impulse_pct":12,"compression_pct":48,
         "candles_to_exit":18,"exit_reason":"target_hit"},
        {"symbol":"ETHUSDT","timeframe":"5m","pattern":"Флаг/Вымпел",
         "direction":"long","outcome":"loss","pnl_r":-0.97,
         "rsi_at_signal":68,"volume_ratio":1.2,
         "impulse_pct":9,"compression_pct":35,
         "candles_to_exit":6,"exit_reason":"stop_hit"},
    ]

    perf = {"trades_7d": 12, "winrate_7d": 58.3, "avg_r_7d": 0.31}

    prompt = build_prompt(signal, btc, similar, perf)

    print("\n" + "─"*60)
    print("  ПРОМПТ КОТОРЫЙ ОТПРАВЛЯЕТСЯ В CLAUDE:")
    print("─"*60)
    print(prompt)

    print("─"*60)
    print("  ПРИМЕР ОТВЕТА ОТ CLAUDE (симуляция):")
    print("─"*60)

    fake_response = {
        "score": 7.8,
        "verdict": "BUY",
        "confidence": "MEDIUM",
        "summary": "Качественный флаг после сильного импульса, BTC в тренде, RSI нейтральный",
        "pros": [
            "Флаг/Вымпел — один из самых надёжных паттернов продолжения",
            "RSI 52 идеально для лонга — нет перекупленности",
            "Объём 1.8x подтверждает интерес покупателей",
            "BTC растёт +3.8%/24ч — рыночный контекст поддерживает"
        ],
        "cons": [
            "Похожий флаг на ETHUSDT с высоким RSI (68) дал убыток",
            "Малое количество исторических данных для уверенной оценки"
        ],
        "risk_note": "Следи за объёмом на пробое — должен быть >2x среднего",
        "suggested_action": "войти"
    }

    print(json.dumps(fake_response, ensure_ascii=False, indent=2))

    # Симулируем JudgeResult
    result = JudgeResult(signal, fake_response, btc, similar, JUDGE_CFG)
    print(result.full_report())

    print("═"*60)
    print("  Чтобы использовать реально:")
    print("  1. set ANTHROPIC_API_KEY=your_key")
    print("  2. python claude_judge.py")
    print("  Ключ: https://console.anthropic.com/settings/keys")
    print("═"*60 + "\n")


# ─────────────────────────────────────────────
#  ТОЧКА ВХОДА
# ─────────────────────────────────────────────

if __name__ == "__main__":
    p = argparse.ArgumentParser(
        description="Claude API — AI-судья сигналов",
        formatter_class=argparse.RawTextHelpFormatter,
    )
    p.add_argument("--db",        default="trading.db")
    p.add_argument("--signal-id", type=int, metavar="ID",
                   help="Оценить только один сигнал по ID")
    p.add_argument("--dry-run",   action="store_true",
                   help="Не записывать результаты в БД")
    p.add_argument("--demo",      action="store_true",
                   help="Показать пример промпта без вызова API")
    p.add_argument("--threshold", type=float,
                   default=JUDGE_CFG["min_score_to_trade"],
                   help=f"Порог score для прохождения (по умолч. {JUDGE_CFG['min_score_to_trade']})")
    p.add_argument("--verbose",   action="store_true",
                   help="Показывать полный отчёт по каждому сигналу")
    args = p.parse_args()

    if args.demo:
        run_demo()
        sys.exit(0)

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s  %(levelname)-8s  %(message)s",
                        datefmt="%H:%M:%S")
    logger = setup_logger(JUDGE_CFG)

    cfg = JUDGE_CFG.copy()
    cfg["min_score_to_trade"] = args.threshold

    db    = DB(args.db)
    stats = run_judge(db, logger, cfg,
                      dry_run   = args.dry_run,
                      signal_id = args.signal_id)

    if args.verbose and stats.get("results"):
        for result in stats["results"]:
            print(result.full_report())

    db.close()
