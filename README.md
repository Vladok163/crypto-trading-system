# 🤖 Crypto Trading System

> Automated algorithmic trading system for Bybit futures with AI-powered signal scoring, ML optimization, and real-time Telegram notifications.

![Python](https://img.shields.io/badge/Python-3.11-blue)
![Bybit](https://img.shields.io/badge/Exchange-Bybit-orange)
![Claude](https://img.shields.io/badge/AI-Claude%20Sonnet-purple)
![License](https://img.shields.io/badge/License-MIT-green)

## 📊 Live Results

```
Total trades:  600+
Win Rate:      47-55% (depending on market regime)
Avg R:         0.27
Total R:       +119R
Best day:      +44.9R  (WR=61%,  67 trades)
```

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────┐
│                    main.py (Orchestrator)            │
│              APScheduler — every 5 min               │
└──────┬──────────────┬──────────────┬────────────────┘
       │              │              │
       ▼              ▼              ▼
┌──────────┐   ┌──────────┐   ┌──────────────┐
│ Scanner  │   │  Scorer  │   │   Tracker    │
│ 400 coins│   │ 5-level  │   │  TP/SL/Trail │
│ patterns │   │ ML score │   │  Live sync   │
└──────────┘   └──────────┘   └──────────────┘
       │              │              │
       ▼              ▼              ▼
┌─────────────────────────────────────────────────────┐
│              SQLite Database (trading.db)            │
│        signals → trades → results → features        │
└─────────────────────────────────────────────────────┘
       │              │              │
       ▼              ▼              ▼
┌──────────┐   ┌──────────┐   ┌──────────────┐
│  Bybit   │   │ Telegram │   │    Claude    │
│   API    │   │   Bot    │   │   Analyst    │
│ Live/Paper│  │ Alerts  │   │ Night Report │
└──────────┘   └──────────┘   └──────────────┘
```

## ✨ Features

### 🔍 Signal Detection
- Scans **400+ Bybit futures** every 5 minutes across 2 timeframes (15m, 1h)
- Detects chart patterns: **Flag/Pennant, Triangle, Wedge**
- Parallel scanning with ThreadPoolExecutor
- Real-time liquidity check via Bybit API (`turnover24h`)

### 🎯 5-Level Signal Scoring
```
Level 1: Hard Filters    → liquidity, RR, pump detection, BTC panic
Level 2: Group Scores    → Technical, Pattern, Market, Flow, History
Level 3: Interaction     → bonus for combined signals
Level 4: BTC Regime      → multiplier based on trend/chop/volatile
Level 5: Probability     → sigmoid normalization → threshold filter
```

### 🤖 AI Integration
- **Claude Analyst** — nightly report at 3:00 UTC
  - Analyzes 500+ closed trades
  - Auto-adjusts scorer weights via database
  - Identifies best patterns, sessions, market regimes
- **Claude Judge** — real-time signal evaluation
- **AI Score** — saved as ML feature for XGBoost

### 📈 Dual Trading Mode
```python
# Paper trading — always open, full statistics
# Live trading — parallel, filtered by additional criteria
LIVE_CFG = {
    "enabled":      True,
    "deposit":      100,      # $100 real deposit
    "leverage":     3,        # 3x cross margin
    "risk_pct":     1.0,      # 1% risk per trade
    "min_ai_score": 5.5,
    "trailing_pct": 1.5,      # 1.5% trailing stop
}
```

### 📉 Risk Management
- **Trailing Stop** — converted to USDT for Bybit API (auto-adjusted for cheap coins)
- **Position Sizing** — risk-adjusted with leverage consideration
- **BTC Regime Filter** — no trading in `trend_down` (WR=20% historically)
- **Impulse Filter** — rejects pumps >20%
- **Liquidity Filter** — minimum $500K/24h turnover

### 🧠 Machine Learning Pipeline
- Saves **41 features** per trade for XGBoost training
- Features include: RSI, volume_ratio, compression, impulse, session_hour,
  rr_planned, tp_pct, dist_to_resistance, symbol_wr_30d, funding_rate,
  hour_sin/cos, dow_sin/cos, impulse_x_pattern, etc.
- Current AUC: **0.556** (growing with more data)
- Target: 1000+ trades → reliable model

### 📱 Telegram Bot
```
/status  — open positions + stats
/score   — current scorer parameters  
/risk    — exposure by regime
/ping    — system health check
```
- Morning/evening daily summaries
- Real-time alerts for new signals
- Live trade notifications with P&L

## 🛠️ Tech Stack

| Component | Technology |
|-----------|-----------|
| Language | Python 3.11 |
| Scheduler | APScheduler |
| Database | SQLite (aiosqlite) |
| Exchange | Bybit REST + WebSocket |
| AI | Anthropic Claude Sonnet |
| ML | scikit-learn, XGBoost |
| Charts | pandas, numpy |
| Notifications | Telegram Bot API |
| Deployment | Ubuntu 22.04 VPS |

## 📁 Project Structure

```
├── main.py              # Orchestrator, scheduler, live trading engine
├── scheduled_scanner.py # Pattern detection, 400 coins parallel scan
├── signal_scorer.py     # 5-level scoring system (interface only)
├── tracker.py           # Position tracking, TP/SL/trailing management
├── bybit_order.py       # Bybit API client, order execution
├── claude_analyst.py    # Nightly AI analysis and weight optimization
├── claude_judge.py      # Real-time signal evaluation
├── ai_filter.py         # AI-based signal filtering
├── database.py          # SQLite ORM, trade/signal/result models
├── telegram_bot.py      # Bot commands and notifications
├── optimizer.py         # Parameter optimization
├── pattern_scanner.py   # Chart pattern detection algorithms
├── scanner.py           # Multi-market scanner (US stocks, MOEX, crypto)
├── ws_monitor.py        # WebSocket price monitoring
├── oi_bot.py            # Open Interest monitoring
└── bybit_api.py         # Low-level Bybit API wrapper
```

## 🚀 Quick Start

### 1. Clone and install
```bash
git clone https://github.com/yourusername/crypto-trading-system
cd crypto-trading-system
pip install -r requirements.txt
```

### 2. Configure
```bash
cp config.example.py config.py
# Edit config.py with your API keys
```

### 3. Run
```bash
# Full system
python main.py

# Paper trading only (no real money)
python main.py --paper-only

# Single scan
python main.py --once
```

## ⚙️ Configuration

Create `config.py` (not committed to git):

```python
SYSTEM_CFG = {
    "bybit_api_key":     "YOUR_BYBIT_API_KEY",
    "bybit_api_secret":  "YOUR_BYBIT_API_SECRET", 
    "telegram_token":    "YOUR_TELEGRAM_TOKEN",
    "telegram_chat_id":  "YOUR_CHAT_ID",
    "anthropic_api_key": "YOUR_ANTHROPIC_API_KEY",
}
```

## 📊 Statistics Module

The `scanner.py` module works independently for stock/crypto scanning:

```bash
# Scan US stocks
python scanner.py

# Scan Moscow Exchange
python scanner.py --market moex

# Scan crypto
python scanner.py --market crypto

# Custom tickers
python scanner.py --tickers AAPL TSLA NVDA

# Adjust filters
python scanner.py --volume-mult 1.2 --rsi-max 75 --output results.csv
```

## 📈 Performance Analysis

Key findings from 600+ trades:
- **Flag/Pennant SHORT** — best pattern: WR=57%, avgR=0.50, totalR=+102R
- **Impulse 7-10%** — optimal range: WR=53%
- **BTC Volatile regime** — best: WR=52%, avgR=0.37
- **Sessions 14:00, 16:00, 18:00 UTC** — highest win rate (62-69%)

## 🔒 Security Notes

- API keys stored in environment variables / separate config file
- `signal_scorer.py` scoring logic not published (proprietary IP)
- Paper trading mode for testing without real money risk

## 📝 License

MIT License — feel free to use the architecture and approach.
The scoring algorithm is proprietary and not included.

---

*Built with ❤️ using Python, Bybit API, and Claude AI*
