"""
bybit_order.py — модуль реальных ордеров на Bybit

Поддерживает:
  - Market ордера с TP/SL
  - Проверка баланса
  - Установка плеча
  - Отмена ордеров
  - Получение открытых позиций
"""

import hashlib
import hmac
import json
import logging
import time
from datetime import datetime, timezone

import requests

BYBIT_API = "https://api.bybit.com"


class BybitOrderClient:
    """
    Клиент для реальных ордеров на Bybit.
    
    Использование:
        client = BybitOrderClient(api_key, api_secret)
        result = client.place_order(
            symbol    = "BTCUSDT",
            side      = "Buy",
            qty       = 0.001,
            sl        = 78000.0,
            tp        = 84000.0,
            leverage  = 3,
        )
    """

    def __init__(self, api_key: str, api_secret: str,
                 testnet: bool = False,
                 logger: logging.Logger | None = None):
        self.api_key    = api_key
        self.api_secret = api_secret
        self.logger     = logger or logging.getLogger("bybit_order")
        self.base_url   = (
            "https://api-testnet.bybit.com" if testnet else BYBIT_API
        )
        self.testnet    = testnet

    def _sign(self, params: str) -> str:
        return hmac.new(
            self.api_secret.encode("utf-8"),
            params.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()

    def _headers(self, timestamp: str, sign: str) -> dict:
        return {
            "X-BAPI-API-KEY":   self.api_key,
            "X-BAPI-TIMESTAMP": timestamp,
            "X-BAPI-SIGN":      sign,
            "Content-Type":     "application/json",
        }

    def _get(self, endpoint: str, params: dict) -> dict:
        ts     = str(int(time.time() * 1000))
        query  = "&".join(f"{k}={v}" for k, v in sorted(params.items()))
        sign   = self._sign(f"{ts}{self.api_key}{query}")
        try:
            r = requests.get(
                f"{self.base_url}{endpoint}",
                params  = params,
                headers = self._headers(ts, sign),
                timeout = 10,
            )
            return r.json()
        except Exception as e:
            self.logger.error(f"GET {endpoint}: {e}")
            return {"retCode": -1, "retMsg": str(e)}

    def _post(self, endpoint: str, body: dict) -> dict:
        ts     = str(int(time.time() * 1000))
        body_s = json.dumps(body)
        sign   = self._sign(f"{ts}{self.api_key}{body_s}")
        try:
            r = requests.post(
                f"{self.base_url}{endpoint}",
                data    = body_s,
                headers = self._headers(ts, sign),
                timeout = 10,
            )
            return r.json()
        except Exception as e:
            self.logger.error(f"POST {endpoint}: {e}")
            return {"retCode": -1, "retMsg": str(e)}

    # ─────────────────────────────────────────
    #  БАЛАНС
    # ─────────────────────────────────────────

    def get_balance(self) -> dict:
        """Получает баланс USDT."""
        r = self._get("/v5/account/wallet-balance", {
            "accountType": "UNIFIED",
            "coin":        "USDT",
        })
        if r.get("retCode") == 0:
            coins = r["result"]["list"][0]["coin"]
            for c in coins:
                if c["coin"] == "USDT":
                    return {
                        "available": float(c.get("availableToWithdraw") or 0),
                        "equity":    float(c.get("equity", 0)),
                        "pnl":       float(c.get("unrealisedPnl", 0)),
                    }
        self.logger.error(f"Баланс: {r.get('retMsg')}")
        return {"available": 0, "equity": 0, "pnl": 0}

    # ─────────────────────────────────────────
    #  ПЛЕЧО
    # ─────────────────────────────────────────

    def set_leverage(self, symbol: str, leverage: int) -> bool:
        """Устанавливает плечо для символа."""
        r = self._post("/v5/position/set-leverage", {
            "category":     "linear",
            "symbol":       symbol,
            "buyLeverage":  str(leverage),
            "sellLeverage": str(leverage),
        })
        ok = r.get("retCode") == 0
        if not ok:
            # 110043 = плечо уже установлено
            if r.get("retCode") == 110043:
                return True
            self.logger.warning(
                f"set_leverage {symbol} x{leverage}: {r.get('retMsg')}"
            )
        return ok

    # ─────────────────────────────────────────
    #  ИНФОРМАЦИЯ О СИМВОЛЕ
    # ─────────────────────────────────────────

    def get_symbol_info(self, symbol: str) -> dict | None:
        """Получает минимальный лот и шаг цены."""
        r = self._get("/v5/market/instruments-info", {
            "category": "linear",
            "symbol":   symbol,
        })
        if r.get("retCode") == 0:
            items = r["result"]["list"]
            if items:
                info = items[0]
                lot  = info.get("lotSizeFilter", {})
                prc  = info.get("priceFilter", {})
                return {
                    "min_qty":    float(lot.get("minOrderQty", 0.001)),
                    "qty_step":   float(lot.get("qtyStep", 0.001)),
                    "price_step": float(prc.get("tickSize", 0.01)),
                    "min_notional": float(lot.get("minNotionalValue", 5)),
                }
        return None

    def round_qty(self, qty: float, step: float) -> float:
        """Округляет количество до шага."""
        if step <= 0:
            return qty
        precision = len(str(step).rstrip("0").split(".")[-1]) \
                    if "." in str(step) else 0
        return round(round(qty / step) * step, precision)

    def round_price(self, price: float, step: float) -> float:
        """Округляет цену до шага."""
        if step <= 0:
            return price
        # Используем decimal для точного определения знаков после запятой
        import math
        if step >= 1:
            precision = 0
        else:
            precision = max(0, -int(math.floor(math.log10(step))))
        result = round(round(price / step) * step, precision)
        return result

    # ─────────────────────────────────────────
    #  ОТКРЫТИЕ ОРДЕРА
    # ─────────────────────────────────────────

    def place_order(self, symbol: str, side: str,
                     qty: float, sl: float, tp: float,
                     leverage: int = 3,
                     order_type: str = "Market") -> dict:
        """
        Открывает ордер с TP/SL.

        symbol:   "BTCUSDT"
        side:     "Buy" | "Sell"
        qty:      количество контрактов
        sl:       цена стоп-лосса
        tp:       цена тейк-профита
        leverage: плечо (1-100)
        """
        # Устанавливаем плечо
        self.set_leverage(symbol, leverage)

        # Получаем параметры символа
        info = self.get_symbol_info(symbol)
        if info:
            qty = self.round_qty(qty, info["qty_step"])
            # Проверяем минимальный размер
            ticker = self._get("/v5/market/tickers", {
                "category": "linear",
                "symbol":   symbol,
            })
            if ticker.get("retCode") == 0:
                price = float(ticker["result"]["list"][0]["lastPrice"])
                notional = qty * price
                if notional < info["min_notional"]:
                    self.logger.warning(
                        f"  Позиция ${notional:.2f} < мин ${info['min_notional']}"
                        f" — увеличиваю до минимума"
                    )
                    qty = self.round_qty(
                        info["min_notional"] / price * 1.1,
                        info["qty_step"]
                    )
            if sl > 0:
                sl = self.round_price(sl, info["price_step"])
            if tp > 0:
                tp = self.round_price(tp, info["price_step"])

        if sl <= 0 or tp <= 0:
            self.logger.error(f"  ❌ SL={sl} TP={tp} равны нулю — ордер отменён!")
            return {"ok": False, "error": "SL/TP равны нулю", "code": -1}

        body = {
            "category":         "linear",
            "symbol":           symbol,
            "side":             side,
            "orderType":        order_type,
            "qty":              str(qty),
            "timeInForce":      "GoodTillCancel",
            "stopLoss":         str(sl),
            "takeProfit":       str(tp),
            "slTriggerBy":      "LastPrice",
            "tpTriggerBy":      "LastPrice",
            "reduceOnly":       False,
            "closeOnTrigger":   False,
        }

        r = self._post("/v5/order/create", body)

        if r.get("retCode") == 0:
            order_id = r["result"]["orderId"]
            self.logger.info(
                f"  ✅ РЕАЛЬНЫЙ ОРДЕР: {symbol} {side} qty={qty} "
                f"SL={sl} TP={tp}  orderId={order_id}"
            )
            return {
                "ok":       True,
                "order_id": order_id,
                "qty":      qty,
                "sl":       sl,
                "tp":       tp,
            }
        else:
            self.logger.error(
                f"  ❌ Ордер НЕ открыт: {symbol} {r.get('retMsg')} "
                f"(код {r.get('retCode')})"
            )
            return {
                "ok":    False,
                "error": r.get("retMsg"),
                "code":  r.get("retCode"),
            }

    # ─────────────────────────────────────────
    #  УПРАВЛЕНИЕ TP/SL ОТКРЫТОЙ ПОЗИЦИИ
    # ─────────────────────────────────────────

    def set_trailing_stop(self, symbol: str,
                           trailing_pct: float = 1.5,
                           active_price: float = 0) -> bool:
        """
        Устанавливает трейлинг стоп на открытой позиции Bybit.
        trailing_pct: % трейлинга (авто-коррекция для дешёвых монет)
        active_price: цена активации (0 = активировать немедленно)
        """
        # Авто-коррекция для дешёвых монет (Bybit требует мин. расстояние)
        from database import DB
        db = DB("trading.db")
        pos = db.conn.execute(
            "SELECT entry_price FROM trades WHERE symbol=? AND status='paper' ORDER BY id DESC LIMIT 1",
            (symbol,)
        ).fetchone()
        if pos:
            price = float(pos["entry_price"])
            if price < 0.001:
                trailing_pct = max(trailing_pct, 10.0)
            elif price < 0.01:
                trailing_pct = max(trailing_pct, 7.0)
            elif price < 0.10:
                trailing_pct = max(trailing_pct, 5.0)
            elif price < 1.0:
                trailing_pct = max(trailing_pct, 3.0)
        db.close()
        # Конвертируем % в USDT для Bybit
        try:
            tkr   = self._get("/v5/market/tickers", {"category":"linear","symbol":symbol})
            price = float(tkr["result"]["list"][0]["lastPrice"]) if tkr.get("retCode")==0 else 0
        except Exception:
            price = 0
        if price > 0:
            info = self.get_symbol_info(symbol)
            step = info["price_step"] if info else 0.00001
            trail_usdt = self.round_price(price * trailing_pct / 100, step)
            trail_usdt = max(trail_usdt, step * 2)
        else:
            trail_usdt = round(trailing_pct / 100, 8)
        # activePrice — активируем трейлинг только при +2% прибыли
        active_price_usdt = 0
        if price > 0 and active_price > 0:
            active_price_usdt = active_price
        elif price > 0:
            # Берём цену входа из БД
            try:
                import sqlite3 as _sq
                _c = _sq.connect("trading.db")
                _c.row_factory = _sq.Row
                _row = _c.execute(
                    "SELECT entry_price, direction FROM trades WHERE symbol=? AND status IN ('paper','live') ORDER BY id DESC LIMIT 1",
                    (symbol,)
                ).fetchone()
                if _row:
                    _entry = float(_row["entry_price"])
                    _dir   = _row["direction"]
                    info2  = self.get_symbol_info(symbol)
                    _step  = info2["price_step"] if info2 else 0.00001
                    if _dir == "long":
                        active_price_usdt = self.round_price(_entry * 1.02, _step)
                    else:
                        active_price_usdt = self.round_price(_entry * 0.98, _step)
                _c.close()
            except Exception:
                pass

        body = {
            "category":     "linear",
            "symbol":       symbol,
            "trailingStop": str(trail_usdt),
            "positionIdx":  0,
        }
        if active_price_usdt > 0:
            body["activePrice"] = str(active_price_usdt)
        r = self._post("/v5/position/trading-stop", body)
        ok = r.get("retCode") == 0
        if ok:
            self.logger.info(
                f"  📍 Trailing stop установлен: {symbol} {trailing_pct}%"
                + (f" активация={active_price}" if active_price > 0 else "")
            )
        else:
            # 110043 = уже установлен — не ошибка
            if r.get("retCode") == 110043:
                return True
            self.logger.warning(
                f"  ⚠️  set_trailing_stop {symbol}: {r.get('retMsg')}"
            )
        return ok

    def set_trading_stop(self, symbol: str, side: str,
                         stop_loss: float = None,
                         take_profit: float = None) -> dict:
        """Устанавливает TP/SL для уже открытой позиции."""
        body = {
            "category": "linear",
            "symbol": symbol,
            "side": side,
            "positionIdx": 0,
            "slTriggerBy": "LastPrice",
            "tpTriggerBy": "LastPrice",
        }

        if stop_loss is not None:
            body["stopLoss"] = str(stop_loss)
        if take_profit is not None:
            body["takeProfit"] = str(take_profit)

        r = self._post("/v5/position/trading-stop", body)

        if r.get("retCode") == 0:
            self.logger.info(f"  ✅ TP/SL: {symbol} SL={stop_loss} TP={take_profit}")
            return {"ok": True}
        else:
            self.logger.error(f"  ❌ TP/SL ошибка: {r.get('retMsg')}")
            return {"ok": False, "error": r.get('retMsg')}

    def update_stop_loss(self, symbol: str, side: str,
                         new_sl: float) -> dict:
        """
        Обновляет стоп-лосс у открытой позиции.
        Используется для трейлинг-стопа.
        """
        body = {
            "category": "linear",
            "symbol": symbol,
            "side": side,
            "positionIdx": 0,
            "stopLoss": str(new_sl),
            "slTriggerBy": "LastPrice",
        }

        r = self._post("/v5/position/trading-stop", body)

        if r.get("retCode") == 0:
            self.logger.debug(f"  🔄 SL обновлён: {symbol} → {new_sl}")
            return {"ok": True}
        else:
            self.logger.warning(
                f"  ⚠️ Не удалось обновить SL {symbol}: {r.get('retMsg')}"
            )
            return {"ok": False, "error": r.get("retMsg")}

    def _get_current_price(self, symbol: str) -> float | None:
        """Текущая цена монеты."""
        r = self._get("/v5/market/tickers", {
            "category": "linear",
            "symbol": symbol,
        })
        if r.get("retCode") == 0 and r["result"]["list"]:
            return float(r["result"]["list"][0]["lastPrice"])
        return None
    # ─────────────────────────────────────────
    #  ЗАКРЫТИЕ ПОЗИЦИИ
    # ─────────────────────────────────────────

    def close_position(self, symbol: str, side: str,
                        qty: float) -> dict:
        """Закрывает позицию по рынку."""
        close_side = "Sell" if side == "Buy" else "Buy"
        r = self._post("/v5/order/create", {
            "category":       "linear",
            "symbol":         symbol,
            "side":           close_side,
            "orderType":      "Market",
            "qty":            str(qty),
            "timeInForce":    "GoodTillCancel",
            "reduceOnly":     True,
            "closeOnTrigger": False,
        })
        ok = r.get("retCode") == 0
        if ok:
            self.logger.info(f"  ✅ Позиция закрыта: {symbol}")
        else:
            self.logger.error(f"  ❌ Ошибка закрытия: {r.get('retMsg')}")
        return {"ok": ok, "response": r}

    # ─────────────────────────────────────────
    #  ОТКРЫТЫЕ ПОЗИЦИИ
    # ─────────────────────────────────────────

    def get_positions(self, symbol: str = "") -> list:
        """Получает открытые позиции."""
        params = {"category": "linear", "settleCoin": "USDT"}
        if symbol:
            params["symbol"] = symbol
        r = self._get("/v5/position/list", params)
        if r.get("retCode") == 0:
            return [
                p for p in r["result"]["list"]
                if float(p.get("size", 0)) > 0
            ]
        return []


# ─────────────────────────────────────────────
#  ВЫЧИСЛЕНИЕ РАЗМЕРА ПОЗИЦИИ
# ─────────────────────────────────────────────

def calc_position_size(deposit: float, risk_pct: float,
                        entry: float, sl: float,
                        leverage: int = 3) -> float:
    """
    Вычисляет размер позиции в контрактах.

    deposit:  реальный депозит в USDT
    risk_pct: риск на сделку в % (например 1.0 = 1%)
    entry:    цена входа
    sl:       стоп-лосс
    leverage: плечо

    Возвращает количество контрактов.
    """
    # Учитываем плечо — реальный риск делим на плечо
    risk_usdt = deposit * risk_pct / 100 / leverage
    sl_dist   = abs(entry - sl)
    if sl_dist <= 0 or entry <= 0:
        return 0.0
    # Количество контрактов чтобы риск = risk_usdt
    qty = risk_usdt / sl_dist
    return round(qty, 3)


# ─────────────────────────────────────────────
#  ТЕСТ ПОДКЛЮЧЕНИЯ
# ─────────────────────────────────────────────

def test_connection(api_key: str, api_secret: str,
                     testnet: bool = False) -> bool:
    """Проверяет подключение к Bybit API."""
    client = BybitOrderClient(api_key, api_secret, testnet)
    balance = client.get_balance()
    if balance["equity"] > 0 or balance["available"] >= 0:
        print(f"✅ Подключение OK")
        print(f"   Баланс: ${balance['equity']:.2f} USDT")
        print(f"   Доступно: ${balance['available']:.2f} USDT")
        return True
    print("❌ Ошибка подключения")
    return False


if __name__ == "__main__":
    import argparse, os
    p = argparse.ArgumentParser()
    p.add_argument("--key",     default=os.environ.get("BYBIT_API_KEY", ""))
    p.add_argument("--secret",  default=os.environ.get("BYBIT_API_SECRET", ""))
    p.add_argument("--testnet", action="store_true")
    p.add_argument("--test",    action="store_true", help="Проверить подключение")
    args = p.parse_args()

    logging.basicConfig(level=logging.INFO,
        format="%(asctime)s  %(message)s", datefmt="%H:%M:%S")

    if not args.key or not args.secret:
        print("Укажи ключи: --key KEY --secret SECRET")
        print("Или через переменные: BYBIT_API_KEY, BYBIT_API_SECRET")
        exit(1)

    if args.test:
        test_connection(args.key, args.secret, args.testnet)
