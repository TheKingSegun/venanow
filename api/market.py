"""
api/market.py

Live prices for investments.

- The dollar rate comes from open.er-api.com (free, no key, updated daily).
- NGX share prices need a market data provider: set NGX_PRICE_URL to a JSON endpoint with
  {symbol} in it, for example https://provider.example/ngx/{symbol}. The response must hold
  a price and may hold a date, under any of the common names below. Until it is set, share
  prices are skipped and the app values shares at cost.

Every fetch has a short timeout and a failure only skips that price.
"""

from __future__ import annotations

import datetime as dt
import os
from typing import Callable, Optional

import httpx

from utils.logger import logger

FX_URL = os.getenv("FX_URL", "https://open.er-api.com/v6/latest/USD")
Get = Callable[[str, dict], dict]


def _get(url: str, headers: dict) -> dict:
    r = httpx.get(url, headers=headers, timeout=15)
    r.raise_for_status()
    return r.json()


def usd_ngn(get: Get = _get) -> Optional[dict]:
    try:
        body = get(FX_URL, {})
        rate = float(body["rates"]["NGN"])
        day = dt.datetime.fromtimestamp(body["time_last_update_unix"], dt.timezone.utc).date() if body.get("time_last_update_unix") else dt.date.today()
        return {"pair": "USD/NGN", "rate_date": day.isoformat(), "rate": rate, "source": "open.er-api.com"}
    except Exception as e:  # noqa: BLE001 - a missing rate must not stop the rest
        logger.warning(f"USD/NGN fetch failed: {e}")
        return None


def _pick(body: dict, *names):
    for n in names:
        if body.get(n) is not None:
            return body[n]
    data = body.get("data")
    if isinstance(data, dict):
        return _pick(data, *names)
    return None


def ngx_price(symbol: str, get: Get = _get) -> Optional[dict]:
    template = os.getenv("NGX_PRICE_URL")
    if not template:
        return None
    headers = {"Authorization": f"Bearer {os.environ['NGX_PRICE_KEY']}"} if os.getenv("NGX_PRICE_KEY") else {}
    try:
        body = get(template.format(symbol=symbol.upper()), headers)
        price = _pick(body, "latest_close", "close", "price", "last")
        if price is None:
            return None
        day = str(_pick(body, "trade_date", "date", "as_of") or dt.date.today().isoformat())[:10]
        return {"symbol": symbol.upper(), "quote_date": day, "price": float(price), "currency": "NGN", "source": "ngx-provider"}
    except Exception as e:  # noqa: BLE001
        logger.warning(f"NGX price for {symbol} failed: {e}")
        return None


def refresh(symbols: list[str], get: Get = _get) -> dict:
    quotes = [q for q in (ngx_price(s, get) for s in sorted(set(symbols))) if q]
    fx = usd_ngn(get)
    return {"quotes": quotes, "fx": fx, "shares_configured": bool(os.getenv("NGX_PRICE_URL"))}
