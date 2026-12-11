"""Investment endpoints: live prices and screenshot reading, with the network replaced by fakes."""

import io
import time

import jwt
import pytest
from fastapi.testclient import TestClient
from PIL import Image

from api import market
from api.routes import investments

SECRET = "test-secret-for-hs256-tokens-only"


def token(sub):
    return jwt.encode({"sub": sub, "aud": "authenticated", "role": "authenticated", "exp": int(time.time()) + 3600}, SECRET, algorithm="HS256")


def fake_get(url, headers):
    if "er-api" in url:
        return {"rates": {"NGN": 1374.6}, "time_last_update_unix": 1796860800}
    if "GTCO" in url:
        return {"symbol": "GTCO", "latest_close": 110.1, "trade_date": "2026-12-10"}
    raise RuntimeError("down")


def test_fx_and_share_prices(monkeypatch):
    monkeypatch.setenv("NGX_PRICE_URL", "https://prices.example/ngx/{symbol}")
    got = market.refresh(["GTCO", "MTNN", "GTCO"], get=fake_get)
    assert got["fx"]["rate"] == 1374.6 and got["fx"]["pair"] == "USD/NGN"
    assert [q["symbol"] for q in got["quotes"]] == ["GTCO"]     # MTNN failed and was skipped
    assert got["quotes"][0] == {"symbol": "GTCO", "quote_date": "2026-12-10", "price": 110.1, "currency": "NGN", "source": "ngx-provider"}


def test_shares_skipped_without_provider(monkeypatch):
    monkeypatch.delenv("NGX_PRICE_URL", raising=False)
    got = market.refresh(["GTCO"], get=fake_get)
    assert got["quotes"] == [] and got["shares_configured"] is False and got["fx"]


def png():
    b = io.BytesIO()
    Image.new("RGB", (40, 40), "white").save(b, "PNG")
    return b.getvalue()


def test_screenshot_reading_parses_and_matches():
    reply = {"content": [{"type": "text", "text": 'Here: {"items": [{"label": "US Stocks", "value": "1092.40", "currency": "usd"}, {"label": "Cowrywise Savings", "value": 2185000, "currency": "NGN"}, {"label": "bad"}]}'}]}
    items = investments.read_screenshot(png(), "k", post=lambda body: reply)
    assert items == [{"label": "US Stocks", "value": 1092.4, "currency": "USD"}, {"label": "Cowrywise Savings", "value": 2185000.0, "currency": "NGN"}]
    hs = [{"id": "h1", "name": "Cowrywise savings plan"}, {"id": "h4", "name": "Risevest US stocks"}]
    assert investments._match("Cowrywise Savings", hs) == "h1"
    assert investments._match("US Stocks", hs) == "h4"
    assert investments._match("Dollar wallet", hs) is None


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("SUPABASE_JWT_SECRET", SECRET)
    from api import db
    monkeypatch.setattr(db, "app_user_id", lambda a: {"auth-a": "user-a"}.get(a))
    monkeypatch.setattr(db, "user_holdings", lambda uid: [{"id": "h2", "name": "GTCO shares", "kind": "ngx", "symbol": "GTCO"}])
    saved = {}
    monkeypatch.setattr(db, "save_quotes", lambda rows: saved.setdefault("q", rows) and len(rows))
    monkeypatch.setattr(db, "save_fx", lambda rows: saved.setdefault("fx", rows) and len(rows))
    monkeypatch.setattr(market, "_get", fake_get)
    monkeypatch.setattr(market, "refresh", lambda symbols, get=fake_get: market.__dict__["_refresh_orig"](symbols, fake_get))
    from api.main import app
    c = TestClient(app)
    c.saved = saved
    return c


market._refresh_orig = market.refresh


def test_refresh_needs_sign_in(client):
    assert client.post("/api/market/refresh").status_code == 401


def test_refresh_stores_prices(client, monkeypatch):
    monkeypatch.setenv("NGX_PRICE_URL", "https://prices.example/ngx/{symbol}")
    r = client.post("/api/market/refresh", headers={"Authorization": f"Bearer {token('auth-a')}"})
    assert r.status_code == 200 and r.json()["quotes"] == 1 and r.json()["fx"] is True
    assert client.saved["q"][0]["symbol"] == "GTCO"


def test_scan_without_key_says_so(client, monkeypatch):
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    r = client.post("/api/investments/scan", files={"file": ("s.png", png())}, headers={"Authorization": f"Bearer {token('auth-a')}"})
    assert r.status_code == 503 and "by hand" in r.json()["detail"]
