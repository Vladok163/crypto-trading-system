"""
╔══════════════════════════════════════════════════════════╗
║   BYBIT_API.PY — работа с Bybit                          ║
║                                                          ║
║  Два режима:                                             ║
║    1. Данные (без ключей) — свечи, тикеры, топ монет     ║
║    2. Торговля (с ключами) — ордера, позиции, баланс     ║
║                                                          ║
║  Использование в сканере:                                ║
║    from bybit_api import BybitData                       ║
║    data = BybitData()                                    ║
║    df   = data.get_klines("BTCUSDT", "5")                ║
║    syms = data.get_top_symbols(100)                      ║
║                                                          ║
║  Использование для торговли:                             ║
║    from bybit_api import BybitTrader                     ║
║    trader = BybitTrader(api_key, api_secret)             ║
║    trader.place_order("BTCUSDT", "Buy", 0.001, 79000)   ║
╚══════════════════════════════════════════════════════════╝
"""

import time
import logging
import hashlib
import hmac
from datetime import datetime, timezone
from typing import Literal

import pandas as pd
import numpy as np
import requests

# ─────────────────────────────────────────────
#  КОНФИГ
# ─────────────────────────────────────────────

BYBIT_CFG = {
    # API ключи для торговли (получи на bybit.com/app/user/api-management)
    # Для получения данных ключи НЕ нужны
    "api_key":    "",       # вставь свой API key
    "api_secret": "",       # вставь свой API secret

    # Endpoints
    "base_url":      "https://api.bybit.com",
    "testnet_url":   "https://api-testnet.bybit.com",  # тестовая сеть

    # Использовать тестнет? (True пока не готов к реальной торговле)
    "testnet":    True,

    # Категория (linear = USDT фьючерсы)
    "category":   "linear",

    # Таймауты
    "timeout":    10,
    "recv_window": 5000,
}

# Маппинг таймфреймов Bybit → наши обозначения
TF_MAP = {
    "1m":  "1",
    "3m":  "3",
    "5m":  "5",
    "15m": "15",
    "30m": "30",
    "1h":  "60",
    "4h":  "240",
    "1d":  "D",
}


# ─────────────────────────────────────────────
#  БАЗОВЫЙ HTTP КЛИЕНТ
# ─────────────────────────────────────────────

class BybitHTTP:
    """Базовый HTTP клиент для Bybit API v5."""

    def __init__(self, cfg: dict = BYBIT_CFG):
        self.cfg      = cfg
        self.base_url = (cfg["testnet_url"] if cfg.get("testnet")
                         else cfg["base_url"])
        self.session  = requests.Session()
        self.session.headers.update({
            "Content-Type": "application/json",
        })
        self.logger = logging.getLogger("bybit_api")

    def _sign(self, params: str, timestamp: str) -> str:
        """HMAC-SHA256 подпись для приватных запросов."""
        key    = self.cfg.get("api_secret", "")
        msg    = f"{timestamp}{self.cfg.get('api_key','')}{self.cfg['recv_window']}{params}"
        return hmac.new(
            key.encode(), msg.encode(), hashlib.sha256
        ).hexdigest()

    def get(self, path: str, params: dict = None,
            signed: bool = False) -> dict:
        """GET запрос к Bybit API."""
        url    = self.base_url + path
        params = params or {}

        if signed:
            ts     = str(int(time.time() * 1000))
            qs     = "&".join(f"{k}={v}" for k, v in sorted(params.items()))
            sig    = self._sign(qs, ts)
            self.session.headers.update({
                "X-BAPI-API-KEY":     self.cfg.get("api_key", ""),
                "X-BAPI-TIMESTAMP":   ts,
                "X-BAPI-SIGN":        sig,
                "X-BAPI-RECV-WINDOW": str(self.cfg["recv_window"]),
            })

        try:
            r = self.session.get(url, params=params,
                                 timeout=self.cfg["timeout"])
            r.raise_for_status()
            data = r.json()

            if data.get("retCode") != 0:
                raise RuntimeError(
                    f"Bybit API error {data.get('retCode')}: "
                    f"{data.get('retMsg')}"
                )
            return data

        except requests.exceptions.RequestException as e:
            raise RuntimeError(f"HTTP error: {e}")

    def post(self, path: str, body: dict = None) -> dict:
        """POST запрос (для ордеров)."""
        url  = self.base_url + path
        body = body or {}
        ts   = str(int(time.time() * 1000))
        import json
        body_str = json.dumps(body)
        sig  = self._sign(body_str, ts)

        self.session.headers.update({
            "X-BAPI-API-KEY":     self.cfg.get("api_key", ""),
            "X-BAPI-TIMESTAMP":   ts,
            "X-BAPI-SIGN":        sig,
            "X-BAPI-RECV-WINDOW": str(self.cfg["recv_window"]),
        })

        try:
            r = self.session.post(url, data=body_str,
                                  timeout=self.cfg["timeout"])
            r.raise_for_status()
            data = r.json()
            if data.get("retCode") != 0:
                raise RuntimeError(
                    f"Bybit API error {data.get('retCode')}: "
                    f"{data.get('retMsg')}"
                )
            return data
        except requests.exceptions.RequestException as e:
            raise RuntimeError(f"HTTP error: {e}")


# ─────────────────────────────────────────────
#  ПОЛУЧЕНИЕ ДАННЫХ (без ключей)
# ─────────────────────────────────────────────

class BybitData(BybitHTTP):
    """
    Получение рыночных данных с Bybit.
    Не требует API ключей — работает для любого IP включая РФ.
    """

    def get_klines(self, symbol: str, interval: str = "5m",
                   limit: int = 200) -> pd.DataFrame | None:
        """
        Загружает свечи с Bybit.

        interval: "1m", "5m", "15m", "30m", "1h", "4h", "1d"
        Возвращает DataFrame с колонками Open/High/Low/Close/Volume
        с timezone-aware индексом UTC.
        """
        bybit_interval = TF_MAP.get(interval, interval.replace("m",""))

        try:
            data = self.get("/v5/market/kline", {
                "category": self.cfg["category"],
                "symbol":   symbol,
                "interval": bybit_interval,
                "limit":    limit,
            })

            rows = data["result"]["list"]
            if not rows:
                return None

            # Bybit возвращает в обратном порядке (новые первые)
            rows = list(reversed(rows))

            df = pd.DataFrame(rows, columns=[
                "timestamp", "Open", "High", "Low", "Close", "Volume", "turnover"
            ])

            df["timestamp"] = pd.to_datetime(
                df["timestamp"].astype(float), unit="ms", utc=True
            )
            df = df.set_index("timestamp")

            for col in ["Open", "High", "Low", "Close", "Volume"]:
                df[col] = df[col].astype(float)

            return df[["Open", "High", "Low", "Close", "Volume"]]

        except Exception as e:
            self.logger.debug(f"get_klines {symbol}: {e}")
            return None

    def get_top_symbols(self, n: int = 100,
                        min_volume: float = 0) -> list[str]:
        """
        Топ N USDT-фьючерсов по объёму за 24ч.
        Работает без ключей.
        """
        try:
            data = self.get("/v5/market/tickers", {
                "category": self.cfg["category"],
            })

            tickers = data["result"]["list"]

            # Фильтруем только USDT пары
            usdt = [
                t for t in tickers
                if t["symbol"].endswith("USDT")
                and not t["symbol"].startswith("USDT")
                and float(t.get("turnover24h", 0)) > min_volume
            ]

            # Сортируем по объёму в USDT
            usdt.sort(
                key=lambda x: float(x.get("turnover24h", 0)),
                reverse=True,
            )

            symbols = [t["symbol"] for t in usdt[:n]]
            self.logger.info(f"Bybit: получено {len(symbols)} символов")
            return symbols

        except Exception as e:
            self.logger.error(f"get_top_symbols: {e}")
            # Fallback список
            return [
                "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT",
                "ADAUSDT", "DOGEUSDT", "AVAXUSDT", "LINKUSDT", "DOTUSDT",
                "LTCUSDT", "ATOMUSDT", "NEARUSDT", "APTUSDT", "OPUSDT",
                "ARBUSDT", "INJUSDT", "SUIUSDT", "FETUSDT", "RENDERUSDT",
            ]

    def get_ticker(self, symbol: str) -> dict | None:
        """Текущая цена и статистика по символу."""
        try:
            data = self.get("/v5/market/tickers", {
                "category": self.cfg["category"],
                "symbol":   symbol,
            })
            items = data["result"]["list"]
            if items:
                t = items[0]
                return {
                    "symbol":     t["symbol"],
                    "price":      float(t["lastPrice"]),
                    "change_24h": float(t.get("price24hPcnt", 0)) * 100,
                    "volume_24h": float(t.get("turnover24h", 0)),
                    "high_24h":   float(t.get("highPrice24h", 0)),
                    "low_24h":    float(t.get("lowPrice24h", 0)),
                }
        except Exception as e:
            self.logger.debug(f"get_ticker {symbol}: {e}")
        return None

    def get_orderbook(self, symbol: str,
                      depth: int = 25) -> dict | None:
        """Стакан ордеров."""
        try:
            data = self.get("/v5/market/orderbook", {
                "category": self.cfg["category"],
                "symbol":   symbol,
                "limit":    depth,
            })
            ob = data["result"]
            bids = [(float(p), float(q)) for p, q in ob["b"]]
            asks = [(float(p), float(q)) for p, q in ob["a"]]
            mid  = (bids[0][0] + asks[0][0]) / 2 if bids and asks else 0

            # Дисбаланс bid/ask
            bid_vol = sum(q for _, q in bids[:5])
            ask_vol = sum(q for _, q in asks[:5])
            imbalance = (bid_vol - ask_vol) / (bid_vol + ask_vol) if (bid_vol + ask_vol) > 0 else 0

            return {
                "bids":      bids,
                "asks":      asks,
                "mid_price": round(mid, 8),
                "spread":    round((asks[0][0] - bids[0][0]) / mid * 100, 4),
                "imbalance": round(imbalance, 3),  # >0 = давление покупателей
            }
        except Exception as e:
            self.logger.debug(f"get_orderbook {symbol}: {e}")
        return None

    def ping(self) -> bool:
        """Проверить доступность API."""
        try:
            self.get("/v5/market/time")
            return True
        except Exception:
            return False


# ─────────────────────────────────────────────
#  ТОРГОВЛЯ (нужны API ключи)
# ─────────────────────────────────────────────

class BybitTrader(BybitData):
    """
    Реальное исполнение ордеров на Bybit.
    Требует API ключи с правами на торговлю.

    Получение ключей:
    1. bybit.com → Аккаунт → API Management
    2. Create New Key → выбери "System-generated"
    3. Permissions: Contract - Orders (Read+Write), Position (Read)
    4. Привяжи IP сервера для безопасности
    """

    def __init__(self, api_key: str, api_secret: str,
                 testnet: bool = True):
        cfg = BYBIT_CFG.copy()
        cfg["api_key"]    = api_key
        cfg["api_secret"] = api_secret
        cfg["testnet"]    = testnet
        super().__init__(cfg)

        mode = "TESTNET ⚠️" if testnet else "LIVE 💰"
        self.logger.info(f"BybitTrader инициализирован [{mode}]")

    # ── Аккаунт ─────────────────────────────

    def get_balance(self) -> dict:
        """Баланс USDT счёта."""
        data = self.get("/v5/account/wallet-balance",
                        {"accountType": "UNIFIED"}, signed=True)
        coins = data["result"]["list"][0]["coin"]
        usdt  = next((c for c in coins if c["coin"] == "USDT"), None)
        if usdt:
            return {
                "total":     float(usdt["walletBalance"]),
                "available": float(usdt["availableToWithdraw"]),
                "unrealized_pnl": float(usdt.get("unrealisedPnl", 0)),
            }
        return {"total": 0, "available": 0, "unrealized_pnl": 0}

    def get_positions(self) -> list[dict]:
        """Все открытые позиции."""
        data = self.get("/v5/position/list", {
            "category":   self.cfg["category"],
            "settleCoin": "USDT",
        }, signed=True)

        positions = []
        for p in data["result"]["list"]:
            size = float(p.get("size", 0))
            if size == 0:
                continue
            positions.append({
                "symbol":       p["symbol"],
                "side":         p["side"],          # Buy / Sell
                "size":         size,
                "entry_price":  float(p["avgPrice"]),
                "mark_price":   float(p["markPrice"]),
                "unrealized_pnl": float(p["unrealisedPnl"]),
                "pnl_pct":      float(p.get("curRealisedPnl", 0)),
                "leverage":     float(p.get("leverage", 1)),
                "stop_loss":    float(p.get("stopLoss", 0)),
                "take_profit":  float(p.get("takeProfit", 0)),
            })
        return positions

    # ── Ордера ──────────────────────────────

    def place_order(self, symbol: str,
                    side: Literal["Buy", "Sell"],
                    qty: float,
                    price: float | None = None,
                    order_type: str = "Market",
                    stop_loss: float | None = None,
                    take_profit: float | None = None,
                    reduce_only: bool = False) -> dict:
        """
        Размещение ордера.

        side:       "Buy" = лонг, "Sell" = шорт
        qty:        количество контрактов
        price:      цена (для Limit ордеров)
        order_type: "Market" или "Limit"
        stop_loss:  уровень стоп-лосса
        take_profit: уровень тейк-профита
        """
        body = {
            "category":   self.cfg["category"],
            "symbol":     symbol,
            "side":       side,
            "orderType":  order_type,
            "qty":        str(qty),
            "reduceOnly": reduce_only,
        }

        if price and order_type == "Limit":
            body["price"] = str(price)
        if stop_loss:
            body["stopLoss"]   = str(stop_loss)
            body["slTriggerBy"] = "MarkPrice"
        if take_profit:
            body["takeProfit"]  = str(take_profit)
            body["tpTriggerBy"] = "MarkPrice"

        data = self.post("/v5/order/create", body)
        order = data["result"]

        self.logger.info(
            f"Ордер размещён: {symbol} {side} {qty} "
            f"SL={stop_loss} TP={take_profit} "
            f"orderId={order.get('orderId')}"
        )
        return order

    def close_position(self, symbol: str,
                       size: float, side: str) -> dict:
        """
        Закрыть позицию.
        side: текущая сторона позиции ("Buy" или "Sell")
        """
        close_side = "Sell" if side == "Buy" else "Buy"
        return self.place_order(
            symbol      = symbol,
            side        = close_side,
            qty         = size,
            order_type  = "Market",
            reduce_only = True,
        )

    def set_stop_loss(self, symbol: str,
                      stop_loss: float) -> dict:
        """Обновить стоп-лосс открытой позиции."""
        data = self.post("/v5/position/trading-stop", {
            "category":   self.cfg["category"],
            "symbol":     symbol,
            "stopLoss":   str(stop_loss),
            "slTriggerBy": "MarkPrice",
        })
        self.logger.info(f"SL обновлён: {symbol} → {stop_loss}")
        return data

    def cancel_all_orders(self, symbol: str) -> dict:
        """Отменить все открытые ордера по символу."""
        data = self.post("/v5/order/cancel-all", {
            "category": self.cfg["category"],
            "symbol":   symbol,
        })
        self.logger.info(f"Все ордера отменены: {symbol}")
        return data

    def get_order_history(self, symbol: str = "",
                          limit: int = 20) -> list[dict]:
        """История ордеров."""
        params = {
            "category": self.cfg["category"],
            "limit":    limit,
        }
        if symbol:
            params["symbol"] = symbol

        data  = self.get("/v5/order/history", params, signed=True)
        orders = []
        for o in data["result"]["list"]:
            orders.append({
                "orderId":    o["orderId"],
                "symbol":     o["symbol"],
                "side":       o["side"],
                "qty":        float(o["qty"]),
                "price":      float(o.get("price", 0)),
                "status":     o["orderStatus"],
                "created_at": o["createdTime"],
            })
        return orders

    # ── Риск-менеджмент ──────────────────────

    def calc_qty(self, symbol: str, entry: float,
                 stop_loss: float, risk_usdt: float) -> float:
        """
        Рассчитывает размер позиции по фиксированному риску.
        risk_usdt = сколько USDT готов потерять на этой сделке.
        """
        risk_per_unit = abs(entry - stop_loss)
        if risk_per_unit <= 0:
            return 0.0

        qty = risk_usdt / risk_per_unit

        # Получаем шаг лота для символа
        try:
            info = self.get("/v5/market/instruments-info", {
                "category": self.cfg["category"],
                "symbol":   symbol,
            })
            lot_filter = info["result"]["list"][0]["lotSizeFilter"]
            qty_step   = float(lot_filter["qtyStep"])
            min_qty    = float(lot_filter["minOrderQty"])

            # Округляем до шага
            qty = max(min_qty, round(qty / qty_step) * qty_step)
            qty = round(qty, 8)

        except Exception:
            qty = round(qty, 4)

        return qty


# ─────────────────────────────────────────────
#  ИНТЕГРАЦИЯ С SCHEDULED_SCANNER
# ─────────────────────────────────────────────

# Глобальный инстанс для использования в сканере
_bybit_data = None

def get_bybit_data() -> BybitData:
    """Синглтон — один инстанс на всё приложение."""
    global _bybit_data
    if _bybit_data is None:
        _bybit_data = BybitData()
    return _bybit_data


def get_klines_bybit(symbol: str, interval: str,
                     limit: int = 200) -> pd.DataFrame | None:
    """
    Замена для get_klines из scheduled_scanner.py

    Использование в scheduled_scanner.py:
        # Заменить строку:
        from bybit_api import get_klines_bybit as get_klines
        # Или прямо в функции get_klines():
        #   return get_bybit_data().get_klines(symbol, interval, limit)
    """
    return get_bybit_data().get_klines(symbol, interval, limit)


def get_top_symbols_bybit(n: int = 100) -> list[str]:
    """
    Замена для get_top_symbols из scheduled_scanner.py

    Использование:
        from bybit_api import get_top_symbols_bybit as get_top_symbols
    """
    return get_bybit_data().get_top_symbols(n)


# ─────────────────────────────────────────────
#  КАК ПОДКЛЮЧИТЬ К СИСТЕМЕ
# ─────────────────────────────────────────────

INTEGRATION_GUIDE = """
╔══════════════════════════════════════════════════════╗
║  КАК ПОДКЛЮЧИТЬ BYBIT К СИСТЕМЕ                      ║
╠══════════════════════════════════════════════════════╣

ШАГ 1 — Замена источника данных в scheduled_scanner.py:

    Найди функцию get_klines() и get_top_symbols()
    Замени их тела:

    # В начале файла добавь:
    from bybit_api import get_klines_bybit, get_top_symbols_bybit

    # Функцию get_klines() замени на:
    def get_klines(symbol, interval, limit=200):
        return get_klines_bybit(symbol, interval, limit)

    # Функцию get_top_symbols() замени на:
    def get_top_symbols(n):
        return get_top_symbols_bybit(n)

ШАГ 2 — Замена в ai_filter.py:

    Та же замена — get_klines в check_volume,
    check_volatility, check_btc_context.

ШАГ 3 — Для реальной торговли (когда готов):

    В main.py добавь:
    from bybit_api import BybitTrader

    trader = BybitTrader(
        api_key    = "ВАШ_KEY",
        api_secret = "ВАШ_SECRET",
        testnet    = False,  # False = реальная торговля
    )

    В _open_trades_from_signals вместо db.open_trade():
    if not self.cfg["paper_only"]:
        qty = trader.calc_qty(symbol, entry, sl_final, risk_usdt)
        trader.place_order(symbol, side, qty,
                          stop_loss=sl_final,
                          take_profit=tp_final)

╚══════════════════════════════════════════════════════╝
"""


# ─────────────────────────────────────────────
#  ТОЧКА ВХОДА — ТЕСТ И ДЕМО
# ─────────────────────────────────────────────

if __name__ == "__main__":
    import argparse

    p = argparse.ArgumentParser(description="Bybit API тест")
    p.add_argument("--ping",     action="store_true", help="Проверить соединение")
    p.add_argument("--symbols",  action="store_true", help="Топ-20 символов")
    p.add_argument("--klines",   default="", metavar="SYMBOL",
                   help="Загрузить свечи (напр. BTCUSDT)")
    p.add_argument("--ticker",   default="", metavar="SYMBOL",
                   help="Текущая цена (напр. BTCUSDT)")
    p.add_argument("--orderbook",default="", metavar="SYMBOL",
                   help="Стакан (напр. BTCUSDT)")
    p.add_argument("--tf",       default="5m", help="Таймфрейм")
    p.add_argument("--guide",    action="store_true",
                   help="Показать инструкцию подключения")
    args = p.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%H:%M:%S",
    )

    data = BybitData()

    if args.guide:
        print(INTEGRATION_GUIDE)

    elif args.ping:
        ok = data.ping()
        print(f"Bybit API: {'✅ доступен' if ok else '❌ недоступен'}")

    elif args.symbols:
        print("Загружаю топ-20 символов...")
        symbols = data.get_top_symbols(20)
        for i, s in enumerate(symbols, 1):
            print(f"  {i:>2}. {s}")

    elif args.klines:
        sym = args.klines.upper()
        print(f"Загружаю свечи {sym} {args.tf}...")
        df = data.get_klines(sym, args.tf, limit=10)
        if df is not None:
            print(df.tail(5).to_string())
            print(f"\nВсего свечей: {len(df)}")
            print(f"Последняя цена: {df['Close'].iloc[-1]}")
        else:
            print("Ошибка загрузки")

    elif args.ticker:
        sym = args.ticker.upper()
        t   = data.get_ticker(sym)
        if t:
            print(f"\n{sym}:")
            for k, v in t.items():
                print(f"  {k:<15} {v}")
        else:
            print("Символ не найден")

    elif args.orderbook:
        sym = args.orderbook.upper()
        ob  = data.get_orderbook(sym)
        if ob:
            print(f"\n{sym} Стакан:")
            print(f"  Спред:     {ob['spread']}%")
            print(f"  Mid price: {ob['mid_price']}")
            print(f"  Дисбаланс: {ob['imbalance']:+.3f} "
                  f"({'покупатели' if ob['imbalance'] > 0 else 'продавцы'})")
            print(f"\n  Топ-5 Bids:")
            for price, qty in ob["bids"][:5]:
                print(f"    {price:.6f}  × {qty:.2f}")
            print(f"\n  Топ-5 Asks:")
            for price, qty in ob["asks"][:5]:
                print(f"    {price:.6f}  × {qty:.2f}")
        else:
            print("Ошибка")

    else:
        # Быстрый тест всего
        print("\n" + "═"*50)
        print("  BYBIT API — БЫСТРЫЙ ТЕСТ")
        print("═"*50 + "\n")

        print("1. Проверка соединения...")
        ok = data.ping()
        print(f"   {'✅ OK' if ok else '❌ FAIL'}\n")

        if ok:
            print("2. Топ-5 символов по объёму...")
            symbols = data.get_top_symbols(5)
            for s in symbols:
                print(f"   {s}")

            print(f"\n3. Свечи BTCUSDT 5m (последние 3)...")
            df = data.get_klines("BTCUSDT", "5m", limit=5)
            if df is not None:
                print(df[["Open","High","Low","Close","Volume"]].tail(3).to_string())

            print(f"\n4. Текущая цена BTC...")
            t = data.get_ticker("BTCUSDT")
            if t:
                print(f"   Цена:      ${t['price']:,.2f}")
                print(f"   Изм 24ч:   {t['change_24h']:+.2f}%")
                print(f"   Объём 24ч: ${t['volume_24h']/1e9:.2f}B")

        print(f"\n{'═'*50}")
        print("  Для подключения к сканеру:")
        print("  python bybit_api.py --guide")
        print(f"{'═'*50}\n")
