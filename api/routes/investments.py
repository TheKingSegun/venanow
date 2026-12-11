"""
api/routes/investments.py

- POST /api/market/refresh: fetch today's prices for the caller's NGX holdings and the
  dollar rate, and store them for everyone (market data is shared, prices are not personal).
- POST /api/investments/scan: read balances from a screenshot of an investment app with
  Claude vision and suggest which holding each belongs to. Nothing is saved here; the
  person checks the numbers in the app and saves them.
"""

from __future__ import annotations

import base64
import io
import json
import os
import re
from difflib import SequenceMatcher

from fastapi import APIRouter, File, HTTPException, UploadFile

from api import db, market
from api.auth import CurrentUser
from utils.logger import logger

router = APIRouter()
MAX_IMAGE = 10 * 1024 * 1024

SCAN_PROMPT = """This is a screenshot from an investment or savings app.
List every holding or balance shown, with its current value. Ignore charts, ads and returns
shown as percentages. Reply with JSON only:
{"items": [{"label": "name as shown", "value": 1234.56, "currency": "NGN" or "USD"}]}
Use the currency symbol shown (₦ is NGN, $ is USD). Values are numbers without commas."""


@router.post("/market/refresh")
async def refresh_prices(user=CurrentUser):
    symbols = [h["symbol"] for h in db.user_holdings(user["user_id"]) if h.get("kind") == "ngx" and h.get("symbol")]
    got = market.refresh(symbols)
    n = db.save_quotes(got["quotes"])
    fx = db.save_fx([got["fx"]] if got["fx"] else [])
    note = None if got["shares_configured"] or not symbols else "Share prices need a market data provider on the server; shares are valued at cost until then."
    return {"quotes": n, "fx": bool(fx), "note": note}


def _match(label: str, holdings: list[dict]) -> str | None:
    best, score = None, 0.0
    for h in holdings:
        s = SequenceMatcher(None, label.lower(), h["name"].lower()).ratio()
        if any(w in h["name"].lower() for w in re.findall(r"[a-z]{4,}", label.lower())):
            s += 0.3
        if s > score:
            best, score = h["id"], s
    return best if score >= 0.55 else None


def read_screenshot(image: bytes, api_key: str, post=None) -> list[dict]:
    from PIL import Image
    img = Image.open(io.BytesIO(image)).convert("RGB")
    img.thumbnail((2000, 2000))
    buf = io.BytesIO()
    img.save(buf, "JPEG", quality=88)
    if post is None:
        import httpx

        def post(body):
            r = httpx.post("https://api.anthropic.com/v1/messages", json=body, timeout=90,
                           headers={"x-api-key": api_key, "anthropic-version": "2023-06-01", "content-type": "application/json"})
            r.raise_for_status()
            return r.json()
    resp = post({"model": os.getenv("ANTHROPIC_MODEL", "claude-sonnet-5-5"), "max_tokens": 2000, "messages": [{"role": "user", "content": [
        {"type": "image", "source": {"type": "base64", "media_type": "image/jpeg", "data": base64.b64encode(buf.getvalue()).decode()}},
        {"type": "text", "text": SCAN_PROMPT}]}]})
    text = "".join(b.get("text", "") for b in resp.get("content", []) if b.get("type") == "text")
    m = re.search(r"\{[\s\S]*\}", text)
    if not m:
        return []
    items = []
    for it in json.loads(m.group(0)).get("items", []):
        try:
            items.append({"label": str(it["label"])[:80], "value": float(it["value"]),
                          "currency": "USD" if str(it.get("currency", "")).upper() == "USD" else "NGN"})
        except (KeyError, TypeError, ValueError):
            continue
    return items


@router.post("/investments/scan")
async def scan(file: UploadFile = File(...), user=CurrentUser):
    key = os.getenv("ANTHROPIC_API_KEY")
    if not key:
        raise HTTPException(status_code=503, detail="Reading screenshots is not switched on for this server yet. Enter the values by hand for now.")
    content = await file.read()
    if len(content) > MAX_IMAGE:
        raise HTTPException(status_code=413, detail="Screenshot too large. Maximum 10 MB.")
    try:
        items = read_screenshot(content, key)
    except Exception:
        logger.exception("Screenshot read failed")
        raise HTTPException(status_code=422, detail="Could not read that image. Try a clear screenshot of the portfolio screen.")
    holdings = [h for h in db.user_holdings(user["user_id"]) if h.get("kind") != "ngx"]
    for it in items:
        it["holding_id"] = _match(it["label"], holdings)
    return {"items": items, "note": "Check each value and the holding it belongs to before saving."}
