"""
api/db.py

The API's only route to the database: Supabase's REST interface with the
service key, used server side to read a person's settings and rules and to
store what the pipeline produced. The browser never sees this key; the web
app reads data itself under row level security with the person's own token.

Every function takes the VenaNow user id and filters by it explicitly,
because the service key bypasses row level security.
"""

from __future__ import annotations

import math
import os
from typing import Optional

import httpx
import pandas as pd

from utils.logger import logger

TIMEOUT = 30


def _base() -> str:
    url = os.getenv("SUPABASE_URL", "").rstrip("/")
    if not url or not os.getenv("SUPABASE_SERVICE_KEY"):
        raise RuntimeError("SUPABASE_URL and SUPABASE_SERVICE_KEY must be set.")
    return f"{url}/rest/v1"


def _headers(extra: Optional[dict] = None) -> dict:
    key = os.environ["SUPABASE_SERVICE_KEY"]
    h = {"apikey": key, "Authorization": f"Bearer {key}", "Content-Type": "application/json"}
    return {**h, **(extra or {})}


def _get(table: str, params: dict) -> list[dict]:
    r = httpx.get(f"{_base()}/{table}", headers=_headers(), params=params, timeout=TIMEOUT)
    r.raise_for_status()
    return r.json()


def _post(table: str, rows, prefer: str = "return=representation", params: Optional[dict] = None) -> list[dict]:
    r = httpx.post(f"{_base()}/{table}", headers=_headers({"Prefer": prefer}), json=rows,
                   params=params or {}, timeout=TIMEOUT)
    r.raise_for_status()
    return r.json() if r.text else []


def _clean(v):
    if v is None:
        return None
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return None
    if hasattr(v, "isoformat"):
        return v.isoformat()
    try:
        if pd.isna(v):
            return None
    except (TypeError, ValueError):
        pass
    return v


# ── Reads ─────────────────────────────────────────────────────────────────────

def app_user_id(auth_id: str) -> Optional[str]:
    rows = _get("users", {"select": "id", "auth_id": f"eq.{auth_id}", "limit": "1"})
    return rows[0]["id"] if rows else None


def user_settings(user_id: str) -> dict:
    rows = _get("user_settings", {"select": "*", "user_id": f"eq.{user_id}", "limit": "1"})
    return rows[0] if rows else {}


def user_rules(user_id: str) -> list[dict]:
    return _get("envelope_rules", {"select": "*", "user_id": f"eq.{user_id}", "order": "priority.asc,created_at.asc"})


def custom_groups(user_id: str) -> dict[str, str]:
    rows = _get("envelopes", {"select": "slug,grp", "owner_id": f"eq.{user_id}"})
    return {r["slug"]: r["grp"] for r in rows}


# ── Writes ────────────────────────────────────────────────────────────────────

def ensure_account(user_id: str, bank: str, number: Optional[str], name: Optional[str]) -> str:
    params = {"select": "id", "user_id": f"eq.{user_id}", "bank_name": f"eq.{bank}", "limit": "1"}
    params["account_number"] = f"eq.{number}" if number else "is.null"
    found = _get("bank_accounts", params)
    if found:
        return found[0]["id"]
    return _post("bank_accounts", {"user_id": user_id, "bank_name": bank, "account_number": number,
                                   "account_name": name, "account_type": "savings"})[0]["id"]


def save_statement(user_id: str, file_name: str, file_ext: str, size_kb: int, result) -> dict:
    """Store one processed statement. Lines already stored (same fingerprint) are skipped."""
    meta, rec, df = result.statement_meta, result.reconciliation, result.transactions
    bank = result.bank_detected or "Unknown"
    account_id = ensure_account(user_id, bank, meta.get("account_number"), meta.get("account_name"))

    def iso(d):
        if not d:
            return None
        try:
            return pd.to_datetime(d, dayfirst=True).date().isoformat()
        except (ValueError, TypeError):
            return None

    upload = _post("statement_uploads", {
        "user_id": user_id, "account_id": account_id, "filename": file_name, "file_type": file_ext,
        "file_size_kb": size_kb, "bank_detected": bank,
        "period_start": iso(meta.get("period_start")) or result.period_start,
        "period_end": iso(meta.get("period_end")) or result.period_end,
        "tx_count": result.tx_count, "status": "done", "processed_at": pd.Timestamp.utcnow().isoformat(),
        "stated_debit": _clean(rec.get("stated_debit")), "stated_credit": _clean(rec.get("stated_credit")),
        "parsed_debit": _clean(rec.get("parsed_debit")), "parsed_credit": _clean(rec.get("parsed_credit")),
        "opening_balance": _clean(meta.get("opening_balance")), "closing_balance": _clean(meta.get("closing_balance")),
        "reconciled": rec.get("matches"),
    })[0]

    cats = {c["slug"]: c["id"] for c in _get("categories", {"select": "id,slug"})}
    rows = []
    for _, t in df.sort_values("line_no").iterrows():
        rows.append({
            "user_id": user_id, "account_id": account_id, "upload_id": upload["id"],
            "category_id": cats.get(t.get("category")),
            "tx_date": str(t["tx_date"]), "value_date": _clean(t.get("value_date")),
            "description": str(t["description"])[:500], "raw_description": str(t["raw_desc"])[:1000],
            "amount": float(t["amount"]), "tx_type": t["tx_type"], "balance": _clean(t.get("balance")),
            "reference": _clean(t.get("reference")), "channel": _clean(t.get("channel")),
            "merchant": _clean(t.get("merchant")), "bank_detected": _clean(t.get("bank")),
            "classified_by": t.get("classified_by", "rule"), "confidence": _clean(t.get("confidence")),
            "is_recurring": bool(t.get("is_recurring", False)), "recurring_group": _clean(t.get("recurring_group")),
            "fingerprint": t["fingerprint"], "envelope": t["envelope"], "envelope_source": t["envelope_source"],
            "envelope_confidence": float(t["envelope_confidence"]), "statement_line": int(t["line_no"]),
        })
    inserted = 0
    for i in range(0, len(rows), 200):
        got = _post("transactions", rows[i:i + 200], prefer="resolution=ignore-duplicates,return=representation",
                    params={"on_conflict": "fingerprint", "select": "id"})
        inserted += len(got)
    logger.info(f"Stored upload {upload['id']}: {inserted} new of {len(rows)} lines.")
    return {"upload_id": upload["id"], "inserted": inserted, "duplicates": len(rows) - inserted}


# ── Investments ───────────────────────────────────────────────────────────────

def user_holdings(user_id: str) -> list[dict]:
    return _get("holdings", {"select": "id,name,kind,currency,symbol", "user_id": f"eq.{user_id}"})


def save_quotes(rows: list[dict]) -> int:
    """Upsert share prices (symbol, quote_date, price, currency, source)."""
    if not rows:
        return 0
    _post("price_quotes", rows, prefer="resolution=merge-duplicates,return=minimal", params={"on_conflict": "symbol,quote_date"})
    return len(rows)


def save_fx(rows: list[dict]) -> int:
    if not rows:
        return 0
    _post("fx_rates", rows, prefer="resolution=merge-duplicates,return=minimal", params={"on_conflict": "pair,rate_date"})
    return len(rows)
