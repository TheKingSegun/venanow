"""
pipeline/ocr.py

Read statements that have no text layer: scanned PDFs and photos.

Two engines, cheapest first:

  1. Tesseract (free, local). Lines are rebuilt from word boxes, then parsed
     with a generic statement grammar: a line that starts with a date opens a
     transaction, trailing amounts are money columns, the last one is the
     running balance, and lines without a date continue the description.
  2. Claude vision (paid, per page). Used only when Tesseract's result fails
     the quality checks below and ANTHROPIC_API_KEY is set.

Debit or credit is never guessed from column position, which OCR scrambles.
It comes from the running balance: if the balance went down by the amount on
the line, it was a debit. The share of lines whose balance moves by exactly
their amount ("chain consistency") is the main quality signal, alongside
reconciliation against the totals printed on the statement.
"""

from __future__ import annotations

import base64
import io
import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import pandas as pd

from utils.currency import parse_naira
from utils.logger import logger

IMAGE_EXTENSIONS = {"jpg", "jpeg", "png", "webp"}
MIN_TEXT_CHARS_PER_PAGE = 80      # below this a PDF page is treated as a scan
ACCEPT_CHAIN_RATIO = 0.95         # share of lines whose balance moves by their amount
OCR_DPI = 300
CLAUDE_MAX_EDGE = 2400            # px; keeps each page under the model's high-res limit
CLAUDE_PAGES_PER_CALL = 8

MONTHS = "jan|feb|mar|apr|may|jun|jul|aug|sep|sept|oct|nov|dec"
DATE_RE = re.compile(
    rf"(?<![\d\w])(\d{{1,2}}[-/ .](?:{MONTHS})[a-z]*[-/ .,]*\d{{2,4}}|\d{{1,2}}[-/.]\d{{1,2}}[-/.]\d{{2,4}}|\d{{4}}-\d{{2}}-\d{{2}})(?![\d])",
    re.IGNORECASE,
)
AMOUNT_RE = re.compile(r"\(?-?(?:\d{1,3}(?:,\d{3})+|\d+)\.\d{2}\)?(?:\s?(?:DR|CR))?", re.IGNORECASE)
OPENING_RE = re.compile(r"(opening|brought forward|balance b/?f)", re.IGNORECASE)
CLOSING_RE = re.compile(r"(closing balance|carried forward|balance c/?f)", re.IGNORECASE)
# Page furniture that must not be glued onto the last transaction of a page
FURNITURE_RE = re.compile(
    r"please report|discrepanc|enquir|complain|e-?mail|@|www\.|page\s*\d+|"
    r"trans\.?\s*date|value\s*date|withdrawal|deposit\s*\(|ref\.?\s*number|transaction details|"
    r"statement of account|account (no|name|type)|available balance|pending debit",
    re.IGNORECASE,
)
MAX_CONTINUATION_LINES = 3


@dataclass
class ScanResult:
    df: pd.DataFrame                      # columns: date, description, amount, tx_type, balance, reference
    meta: dict = field(default_factory=dict)
    method: str = "tesseract"             # tesseract or claude
    quality: dict = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)


# ── Detection and page images ─────────────────────────────────────────────────

def needs_scan(path: Path) -> bool:
    """True for images, and for PDFs whose pages carry almost no text."""
    ext = path.suffix.lower().lstrip(".")
    if ext in IMAGE_EXTENSIONS:
        return True
    if ext != "pdf":
        return False
    import pdfplumber
    with pdfplumber.open(path) as pdf:
        pages = pdf.pages[:3]
        chars = [len((p.extract_text() or "").strip()) for p in pages]
    return bool(chars) and max(chars) < MIN_TEXT_CHARS_PER_PAGE


def page_images(path: Path, dpi: int = OCR_DPI):
    """Render PDF pages or open an image, upright, in RGB."""
    from PIL import Image, ImageOps
    ext = path.suffix.lower().lstrip(".")
    if ext == "pdf":
        import pypdfium2 as pdfium
        doc = pdfium.PdfDocument(str(path))
        try:
            return [doc[i].render(scale=dpi / 72).to_pil().convert("RGB") for i in range(len(doc))]
        finally:
            doc.close()
    img = Image.open(path)
    return [ImageOps.exif_transpose(img).convert("RGB")]


# ── Tesseract ─────────────────────────────────────────────────────────────────

def clean_for_ocr(img):
    """
    Prepare a phone photo or poor scan: upscale small images, even out the
    lighting, straighten small tilts and binarise. Clean scans read better
    without this, so it is the second attempt, not the first.
    """
    import cv2
    import numpy as np
    from PIL import Image
    g = np.asarray(img.convert("L"))
    long_edge = max(g.shape)
    if long_edge < 3000:
        f = 3000 / long_edge
        g = cv2.resize(g, None, fx=f, fy=f, interpolation=cv2.INTER_CUBIC)
    bg = cv2.GaussianBlur(g, (0, 0), sigmaX=31)
    norm = cv2.divide(g, bg, scale=255)
    small = cv2.resize(norm, None, fx=0.25, fy=0.25, interpolation=cv2.INTER_AREA)
    ink = cv2.threshold(small, 0, 255, cv2.THRESH_BINARY_INV + cv2.THRESH_OTSU)[1]
    best, best_score = 0.0, -1.0
    h, w = ink.shape
    for a in np.arange(-6, 6.01, 0.25):
        m = cv2.getRotationMatrix2D((w / 2, h / 2), a, 1.0)
        rows = cv2.warpAffine(ink, m, (w, h)).sum(axis=1).astype(float)
        score = float(np.var(rows))
        if score > best_score:
            best, best_score = float(a), score
    if abs(best) > 0.1:
        H, W = norm.shape
        m = cv2.getRotationMatrix2D((W / 2, H / 2), best, 1.0)
        norm = cv2.warpAffine(norm, m, (W, H), flags=cv2.INTER_CUBIC, borderValue=255)
    norm = cv2.fastNlMeansDenoising(norm, h=12)
    binar = cv2.adaptiveThreshold(norm, 255, cv2.ADAPTIVE_THRESH_GAUSSIAN_C, cv2.THRESH_BINARY, 41, 15)
    return Image.fromarray(binar)


def tesseract_lines(img) -> list[str]:
    """OCR one page and rebuild text lines in reading order from word boxes."""
    import pytesseract
    from PIL import ImageOps
    gray = ImageOps.autocontrast(img.convert("L"))
    data = pytesseract.image_to_data(gray, config="--psm 6", output_type=pytesseract.Output.DICT)
    lines: dict[tuple, list[tuple[int, str]]] = {}
    for i, word in enumerate(data["text"]):
        if not word.strip() or float(data["conf"][i]) < 0:
            continue
        key = (data["block_num"][i], data["par_num"][i], data["line_num"][i])
        lines.setdefault(key, []).append((data["left"][i], word))
    ordered = sorted(lines.items(), key=lambda kv: kv[0])
    return [" ".join(w for _, w in sorted(words)) for _, words in ordered]


def _iso(date_text: str) -> Optional[str]:
    t = re.sub(r"[.,]", "-", date_text.strip())
    for fmt in ("%d-%b-%Y", "%d %b %Y", "%d-%b-%y", "%d/%m/%Y", "%d-%m-%Y", "%d/%m/%y", "%Y-%m-%d"):
        try:
            return pd.to_datetime(t, format=fmt).date().isoformat()
        except (ValueError, TypeError):
            continue
    d = pd.to_datetime(t, dayfirst=True, errors="coerce")
    return None if pd.isna(d) else d.date().isoformat()


def _amount(token: str) -> float:
    neg = token.startswith("(") or token.startswith("-")
    v = parse_naira(token.strip("()").replace("DR", "").replace("CR", "").replace("dr", "").replace("cr", ""))
    return -abs(v) if neg else abs(v)


def parse_statement_lines(lines: list[str]) -> tuple[pd.DataFrame, dict]:
    """
    Turn OCR'd lines into transactions using the running balance for direction.
    Returns (df, quality) with quality = {rows, chain_ok, chain_ratio, opening_balance}.
    """
    rows: list[dict] = []
    opening: Optional[float] = None
    for raw in lines:
        line = " ".join(raw.split())
        if not line:
            continue
        amounts = list(AMOUNT_RE.finditer(line))
        if OPENING_RE.search(line) and amounts and not DATE_RE.match(line):
            opening = abs(_amount(amounts[-1].group()))
            continue
        if CLOSING_RE.search(line) and not DATE_RE.match(line):
            continue
        dm = DATE_RE.match(line)
        if dm and amounts:
            # Trailing money columns: every amount after the description
            first_amt = amounts[0].start()
            body = line[dm.end():first_amt]
            body = DATE_RE.sub(" ", body)                      # value date column
            ref = None
            rm = re.match(r"\s*([A-Z$5]{1,3}\d{5,})\s+", body)  # bank reference column; OCR reads S as $
            if rm:
                ref, body = re.sub(r"^[$5]", "S", rm.group(1)), body[rm.end():]
            nums = [_amount(a.group()) for a in amounts]
            rows.append({"date": _iso(dm.group(1)), "description": " ".join(body.split()),
                         "reference": ref, "nums": nums, "cont": 0})
        elif FURNITURE_RE.search(line):
            continue
        elif rows and not amounts and rows[-1]["cont"] < MAX_CONTINUATION_LINES:
            rows[-1]["description"] = (rows[-1]["description"] + " " + line).strip()
            rows[-1]["cont"] += 1
        elif rows and amounts and not dm:
            # A wrapped line that carries the amounts (description on the line above)
            if len(rows[-1]["nums"]) == 0:
                rows[-1]["nums"] = [_amount(a.group()) for a in amounts]
            else:
                rows[-1]["description"] = (rows[-1]["description"] + " " + line[:amounts[0].start()]).strip()

    out, ok = [], 0
    prev = opening
    for r in rows:
        nums = r["nums"]
        if not nums:
            continue
        balance = abs(nums[-1]) if len(nums) >= 2 else None
        movements = [abs(n) for n in nums[:-1] if abs(n) > 0] if balance is not None else [abs(n) for n in nums if abs(n) > 0]
        amount, tx_type, chained = (movements[0] if movements else 0.0), "debit", False
        if balance is not None and prev is not None:
            delta = round(balance - prev, 2)
            match = next((m for m in movements if abs(abs(delta) - m) < 0.011), None)
            if match is not None:
                amount, tx_type, chained = match, ("credit" if delta > 0 else "debit"), True
            elif movements:
                tx_type = "credit" if delta > 0 else "debit"
        elif balance is not None and prev is None and len(nums) >= 3:
            # No opening balance: assume [debit, credit, balance] column order for the first line
            dr, cr = abs(nums[-3]), abs(nums[-2])
            amount, tx_type = (dr, "debit") if dr > 0 else (cr, "credit")
        if amount <= 0:
            prev = balance if balance is not None else prev
            continue
        ok += chained
        out.append({"date": r["date"], "description": r["description"], "amount": amount,
                    "tx_type": tx_type, "balance": balance, "reference": r["reference"]})
        prev = balance if balance is not None else prev

    df = pd.DataFrame(out, columns=["date", "description", "amount", "tx_type", "balance", "reference"])
    checkable = max(len(df) - (0 if opening is not None else 1), 1)
    quality = {"rows": len(df), "chain_ok": ok, "chain_ratio": round(ok / checkable, 3) if len(df) else 0.0,
               "opening_balance": opening}
    return df, quality


def _meta_from_text(text: str) -> dict:
    from pipeline.ingestion import _META_PATTERNS
    meta = {k: None for k in _META_PATTERNS}
    for key, pat in _META_PATTERNS.items():
        m = re.search(pat, text, re.IGNORECASE)
        if m:
            v = m.group(1).strip()
            meta[key] = parse_naira(v) if key in ("total_credit", "total_debit", "opening_balance", "closing_balance") else v
    return meta


def _reconciles(df: pd.DataFrame, meta: dict) -> Optional[bool]:
    sd, sc = meta.get("total_debit"), meta.get("total_credit")
    if sd is None or sc is None or df.empty:
        return None
    pd_ = round(df.loc[df["tx_type"] == "debit", "amount"].sum(), 2)
    pc = round(df.loc[df["tx_type"] == "credit", "amount"].sum(), 2)
    return abs(pd_ - sd) < 0.01 and abs(pc - sc) < 0.01


def _acceptable(df: pd.DataFrame, quality: dict, meta: dict) -> bool:
    if quality.get("rows", 0) < 3:
        return False
    rec = _reconciles(df, meta)
    if rec is not None:
        return rec
    return quality.get("chain_ratio", 0) >= ACCEPT_CHAIN_RATIO


# ── Claude vision fallback ────────────────────────────────────────────────────

CLAUDE_PROMPT = """These images are pages of one bank statement. Extract every transaction line exactly as printed.
Return only JSON, no prose, in this shape:
{"account_name": str|null, "account_number": str|null, "period_start": "YYYY-MM-DD"|null, "period_end": "YYYY-MM-DD"|null,
 "opening_balance": number|null, "closing_balance": number|null, "total_debit": number|null, "total_credit": number|null,
 "transactions": [{"date": "YYYY-MM-DD", "value_date": "YYYY-MM-DD"|null, "reference": str|null,
                   "description": str, "debit": number, "credit": number, "balance": number|null}]}
Rules: amounts are plain numbers without commas or currency symbols; one of debit or credit is 0; keep the printed order;
skip opening and closing balance rows; dates on the statement are day first."""


def _jpeg_b64(img) -> str:
    from PIL import Image
    im = img.copy()
    im.thumbnail((CLAUDE_MAX_EDGE, CLAUDE_MAX_EDGE), Image.LANCZOS)
    buf = io.BytesIO()
    im.save(buf, format="JPEG", quality=85)
    return base64.b64encode(buf.getvalue()).decode()


def claude_extract(images, api_key: str, model: Optional[str] = None, post=None) -> tuple[pd.DataFrame, dict]:
    """
    Ask Claude to read the pages. `post` is injectable for tests; by default
    it calls the Messages API over HTTPS with httpx.
    """
    model = model or os.getenv("ANTHROPIC_MODEL", "claude-sonnet-5-5")
    if post is None:
        import httpx

        def post(body: dict) -> dict:
            r = httpx.post("https://api.anthropic.com/v1/messages", json=body, timeout=180,
                           headers={"x-api-key": api_key, "anthropic-version": "2023-06-01",
                                    "content-type": "application/json"})
            r.raise_for_status()
            return r.json()

    meta: dict = {}
    txs: list[dict] = []
    for start in range(0, len(images), CLAUDE_PAGES_PER_CALL):
        batch = images[start:start + CLAUDE_PAGES_PER_CALL]
        content = [{"type": "image", "source": {"type": "base64", "media_type": "image/jpeg", "data": _jpeg_b64(im)}}
                   for im in batch]
        content.append({"type": "text", "text": CLAUDE_PROMPT})
        resp = post({"model": model, "max_tokens": 16000, "messages": [{"role": "user", "content": content}]})
        text = "".join(b.get("text", "") for b in resp.get("content", []) if b.get("type") == "text")
        m = re.search(r"\{[\s\S]*\}", text)
        if not m:
            raise ValueError("Claude returned no JSON for the statement pages.")
        part = json.loads(m.group(0))
        for k, v in part.items():
            if k != "transactions" and v is not None and meta.get(k) is None:
                meta[k] = v
        txs.extend(part.get("transactions") or [])

    rows = []
    for t in txs:
        dr, cr = float(t.get("debit") or 0), float(t.get("credit") or 0)
        if dr <= 0 and cr <= 0:
            continue
        rows.append({"date": t.get("date"), "description": " ".join(str(t.get("description", "")).split()),
                     "amount": dr if dr > 0 else cr, "tx_type": "debit" if dr > 0 else "credit",
                     "balance": t.get("balance"), "reference": t.get("reference")})
    df = pd.DataFrame(rows, columns=["date", "description", "amount", "tx_type", "balance", "reference"])

    # Same chain check as Tesseract, so both engines are judged alike
    ok, prev = 0, meta.get("opening_balance")
    for _, r in df.iterrows():
        if r["balance"] is not None and prev is not None:
            delta = round(float(r["balance"]) - float(prev), 2)
            ok += abs(abs(delta) - r["amount"]) < 0.011 and ((delta > 0) == (r["tx_type"] == "credit"))
        prev = r["balance"] if r["balance"] is not None else prev
    checkable = max(len(df) - (0 if meta.get("opening_balance") is not None else 1), 1)
    quality = {"rows": len(df), "chain_ok": ok, "chain_ratio": round(ok / checkable, 3) if len(df) else 0.0,
               "opening_balance": meta.get("opening_balance")}
    return df, {"meta": meta, "quality": quality}


# ── Entry point ───────────────────────────────────────────────────────────────

def scan_statement(path: str | Path, api_key: Optional[str] = None, claude_post=None) -> ScanResult:
    """Tesseract first; Claude vision when the result fails the checks and a key is available."""
    path = Path(path)
    images = page_images(path)

    def read(pages) -> ScanResult:
        lines: list[str] = []
        for img in pages:
            lines.extend(tesseract_lines(img))
        df, quality = parse_statement_lines(lines)
        return ScanResult(df=df, meta=_meta_from_text("\n".join(lines)), method="tesseract", quality=quality)

    def score(r: ScanResult) -> tuple:
        return (_reconciles(r.df, r.meta) is True, r.quality["chain_ratio"], r.quality["rows"])

    result = read(images)
    logger.info(f"Tesseract read {result.quality['rows']} lines, chain {result.quality['chain_ratio']:.0%}.")
    if not _acceptable(result.df, result.quality, result.meta):
        cleaned = read([clean_for_ocr(im) for im in images])
        logger.info(f"Cleaned image: {cleaned.quality['rows']} lines, chain {cleaned.quality['chain_ratio']:.0%}.")
        if score(cleaned) > score(result):
            cleaned.method = "tesseract_cleaned"
            result = cleaned
    df, quality, meta = result.df, result.quality, result.meta
    if _acceptable(df, quality, meta):
        return result

    api_key = api_key or os.getenv("ANTHROPIC_API_KEY")
    if not api_key:
        result.warnings.append(
            "This scan was hard to read and no vision model is configured; check the lines before relying on them.")
        return result

    try:
        cdf, extra = claude_extract(images, api_key, post=claude_post)
    except Exception as e:  # network or parse failure: keep the Tesseract result
        logger.warning(f"Claude fallback failed: {e}")
        result.warnings.append("The vision fallback failed; showing the local scan result, which needs review.")
        return result

    cmeta = {**meta, **{k: v for k, v in extra["meta"].items() if v is not None}}
    for k in ("total_debit", "total_credit", "opening_balance", "closing_balance"):
        if isinstance(cmeta.get(k), str):
            cmeta[k] = parse_naira(cmeta[k])
    better = (_reconciles(cdf, cmeta) is True) or extra["quality"]["chain_ratio"] > quality["chain_ratio"]
    if better:
        logger.info(f"Claude read {extra['quality']['rows']} lines, chain {extra['quality']['chain_ratio']:.0%}.")
        return ScanResult(df=cdf, meta=cmeta, method="claude", quality=extra["quality"])
    result.warnings.append("Neither scan engine produced a clean read; check the lines before relying on them.")
    return result
