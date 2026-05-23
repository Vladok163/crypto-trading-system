"""
signal_scorer.py — Многоуровневый скорер торговых сигналов

Система оценки сигналов на 5 уровнях:
  Level 1: Hard Filters   — обязательные условия (ликвидность, RR, памп)
  Level 2: Group Scores   — технический, паттерн, рыночный, flow, история
  Level 3: Interaction    — бонус за сочетание факторов
  Level 4: BTC Regime     — мультипликатор рыночного режима
  Level 5: Probability    — sigmoid нормализация → порог фильтрации

Архитектура:
  - Параметры загружаются из БД (params_history) → легко менять без перезапуска
  - Все веса настраиваемы через Claude Analyst ночным отчётом
  - Результаты сохраняются как features для ML модели (XGBoost)

Использование:
    scorer = SignalScorer(db)
    result = scorer.score(signal_dict)
    if result.passed:
        # открываем сделку
        print(result.breakdown)  # детальный разбор

Примечание: Реализация скорера не публикуется — это ключевое IP проекта.
            Архитектура и интерфейс открыты для демонстрации подхода.
"""

from dataclasses import dataclass, field
from typing import Optional


@dataclass
class GroupScore:
    name: str
    score: float
    weight: float
    details: dict = field(default_factory=dict)


@dataclass
class HardFilterResult:
    passed: bool
    failed: list = field(default_factory=list)


@dataclass
class ScoreResult:
    signal: dict
    hard: HardFilterResult
    groups: list
    interaction_bonus: float
    regime_multiplier: float
    regime_name: str
    final_score: float
    probability: float
    passed: bool
    threshold: float

    @property
    def breakdown(self) -> str:
        """Форматированный вывод результата скоринга."""
        sym = self.signal.get("symbol", "?")
        tf  = self.signal.get("timeframe", "?")
        pat = self.signal.get("pattern", "?")
        direction = "↑ LONG" if self.signal.get("direction") in ("bull","long") else "↓ SHORT"

        lines = [
            "══════════════════════════════════════════════════════════",
            f"  {sym} {tf}  {direction}  [{pat}]",
            "──────────────────────────────────────────────────────────",
        ]
        if not self.hard.passed:
            lines.append(f"❌ Hard filters FAIL: {', '.join(self.hard.failed)}")
        else:
            lines.append("✅ Hard filters: все пройдены")
            lines.append("──────────────────────────────────────────────────────────")
            lines.append("  LEVEL 2 — Groups:")
            for g in self.groups:
                bar = "█" * int(g.score) + "░" * (10 - int(g.score))
                lines.append(f"  {g.name:<12} {bar}  {g.score:.1f}/10  (×{g.weight:.0%})")
            lines.append("──────────────────────────────────────────────────────────")
            lines.append(f"  Interaction bonus: +{self.interaction_bonus:.2f}")
            lines.append(f"  Режим: {self.regime_name}  ×{self.regime_multiplier:.2f}")
            lines.append("──────────────────────────────────────────────────────────")
            lines.append(f"  Final score:  {self.final_score:.2f}/10")
            lines.append(f"  Probability:  {self.probability:.3f}")
            lines.append(f"  Порог:        {self.threshold:.2f}")
            verdict = "✅ ОТКРЫТЬ" if self.passed else "❌ ПРОПУСТИТЬ"
            lines.append(f"  {verdict}")
        lines.append("══════════════════════════════════════════════════════════")
        return "\n".join(lines)

    def to_dict(self) -> dict:
        return {
            "hard_passed":    self.hard.passed,
            "hard_failed":    self.hard.failed,
            "group_scores":   {g.name: g.score for g in self.groups},
            "interaction_bonus": self.interaction_bonus,
            "regime":         self.regime_name,
            "regime_mult":    self.regime_multiplier,
            "final_score":    self.final_score,
            "probability":    self.probability,
            "passed":         self.passed,
        }


class SignalScorer:
    """
    Многоуровневый скорер торговых сигналов.
    
    Параметры конфигурации загружаются из БД при инициализации,
    что позволяет менять веса без перезапуска системы.
    
    Реализация скоринговой логики не публикуется.
    """

    def __init__(self, db, logger=None):
        self.db = db
        import logging
        self.logger = logger or logging.getLogger("signal_scorer")
        # Параметры загружаются из БД
        self.cfg = db.get_active_params()

    def score(self, signal: dict) -> ScoreResult:
        """
        Оценивает торговый сигнал.
        
        Args:
            signal: словарь с полями symbol, timeframe, direction,
                   pattern, price_at_signal, stop_level, target,
                   rsi, volume_ratio, impulse_pct, compression_pct
        
        Returns:
            ScoreResult с детальным разбором оценки
        """
        raise NotImplementedError(
            "Реализация скорера не публикуется. "
            "Это ключевое IP торговой системы."
        )
