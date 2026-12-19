// reader/ingest.js: statement files to transaction rows, ported from pipeline/ingestion.py,
// pipeline/cleaner.py and the line grammar in pipeline/ocr.py.
//
// PDFs: pdfplumber found table cells from the drawn grid. Here pdf.js gives text with
// positions, so columns come from where the header words sit, and each row starts at a
// date in the date column. A second reader, the line grammar used for scans, runs too;
// whichever result adds up to the bank's printed totals (or chains its running balance
// best) is kept.

import { parseNaira, detectBank, detectChannel, extractMerchant, sniffProfile, parseDate, pySlice, pySplitJoin } from "./naira.js";

// ── Python number text, for fingerprints identical to the Python pipeline ──
export const pyFloat = (n) => (Number.isInteger(n) ? n.toFixed(1) : String(n));
async function sha256(text) {
  const buf = await globalThis.crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  return [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, "0")).join("");
}

// ── CSV ────────────────────────────────────────────────────────────────────
export function parseCsv(text) {
  const rows = [];
  let row = [], cell = "", q = false, quoted = false;
  const push = () => { row.push(quoted || cell !== "" ? cell : null); cell = ""; quoted = false; };
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (q) {
      if (c === '"') { if (text[i + 1] === '"') { cell += '"'; i++; } else q = false; }
      else cell += c;
    } else if (c === '"') { q = true; quoted = true; }
    else if (c === ",") push();
    else if (c === "\n" || c === "\r") {
      if (c === "\r" && text[i + 1] === "\n") i++;
      push(); rows.push(row); row = [];
    } else cell += c;
  }
  if (cell !== "" || row.length) { push(); rows.push(row); }
  return rows.filter((r) => r.some((c) => c !== null && String(c).trim() !== ""));
}

const HEADER_WORDS = new Set(["date", "trans date", "transaction date", "value date", "details", "description", "narration",
  "remarks", "particulars", "debit", "credit", "amount", "balance", "withdrawals", "deposits"]);

function findHeaderRow(text) {
  const lines = text.split(/\r?\n/).slice(0, 15);
  for (let i = 0; i < lines.length; i++) {
    const cols = new Set(lines[i].split(",").map((c) => c.trim().toLowerCase().replace(/^"+|"+$/g, "")));
    let n = 0; for (const c of cols) if (HEADER_WORDS.has(c)) n++;
    if (n >= 2) return i;
  }
  return 0;
}

const DATA_DATE = /\d{1,2}[/-]\d{1,2}[/-]\d{2,4}|\d{4}-\d{2}-\d{2}/;
const DATA_AMT = /[\d,]+\.\d{2}/;

/** Table rows (header plus records) from CSV text. Excel sheets come through here as CSV too. */
export function tableFromCsv(text) {
  text = text.replace(/^\uFEFF/, "");
  const skip = findHeaderRow(text);
  const rawLines = text.split(/\r?\n/);
  const all = parseCsv(rawLines.slice(skip).join("\n"));
  if (!all.length) throw new Error("This CSV is empty.");
  const seen = {};
  const headers = all[0].map((h, i) => {
    let name = h == null ? `Unnamed: ${i}` : String(h);
    if (seen[name] != null) { seen[name]++; name = `${name}.${seen[name]}`; } else seen[name] = 0;
    return name;
  });
  const records = all.slice(1).map((r) => Object.fromEntries(headers.map((h, i) => [h, r[i] ?? null])))
    .filter((rec) => { const v = Object.values(rec).map((x) => (x == null ? "nan" : String(x))).join(" "); return DATA_DATE.test(v) || DATA_AMT.test(v); });
  return { headers, records };
}

function col(headers, name) {
  if (!name) return null;
  return headers.find((h) => h === name) || headers.find((h) => h.toLowerCase().trim() === name.toLowerCase()) || null;
}
function parseAmountWithType(v) {
  const s = String(v ?? "").trim();
  const cr = /cr\b/i.test(s), dr = /dr\b/i.test(s);
  const a = parseNaira(v == null ? "nan" : s);
  if (a < 0) return [Math.abs(a), "debit"];
  if (cr) return [a, "credit"];
  if (dr) return [a, "debit"];
  return [a, "debit"];
}

/** Map table records onto tx_date, raw_desc, amount, tx_type, balance using a bank profile or common names. */
export function mapTable({ headers, records }) {
  const p = sniffProfile(headers);
  const lower = Object.fromEntries(headers.map((h) => [h.toLowerCase().trim(), h]));
  for (const [alias, generic] of Object.entries(HEADER_ALIASES)) if (lower[alias] && !lower[generic]) lower[generic] = lower[alias];
  const pickName = (cands) => { for (const c of cands) if (lower[c]) return lower[c]; return null; };
  const dateC = p ? col(headers, p.date) : pickName(["date", "trans date", "transaction date", "value date", "posting date"]);
  const descC = p ? col(headers, p.desc) : pickName(["description", "narration", "details", "remarks", "particulars"]);
  const balC = p ? col(headers, p.balance) : pickName(["balance", "ledger balance", "available balance", "closing balance"]);
  if (!dateC || !descC) throw new Error(`Could not find the date and description columns. Found: ${headers.join(", ")}.`);
  let debitC, creditC, amtC, typeC;
  if (p) { debitC = col(headers, p.debit); creditC = col(headers, p.credit); amtC = col(headers, p.amount); typeC = col(headers, p.type); }
  else {
    debitC = lower["debit"] || lower["withdrawals"] || lower["dr"]; creditC = lower["credit"] || lower["deposits"] || lower["cr"];
    amtC = lower["amount"] || lower["transaction amount"];
    if (!(debitC && creditC) && !amtC) throw new Error("Could not find an amount column in this statement.");
  }
  const refC = lower["reference"] || lower["ref. number"] || null, vdC = lower["value date"] || null;
  return records.map((r) => {
    const out = { tx_date: parseDate(r[dateC]), raw_desc: String(r[descC] ?? "").trim(),
      balance: balC ? parseNaira(r[balC]) : null, reference: refC ? String(r[refC] ?? "").trim() : null,
      value_date: vdC && vdC !== dateC ? parseDate(r[vdC]) : null };
    if (debitC && creditC) {
      const d = parseNaira(r[debitC]), c = parseNaira(r[creditC]);
      out.amount = d > 0 ? d : c; out.tx_type = d > 0 ? "debit" : "credit";
    } else if (amtC && typeC) {
      out.amount = parseNaira(r[amtC]);
      const t = String(r[typeC] ?? "nan").toLowerCase().trim();
      out.tx_type = ["cr", "credit", "deposit"].some((w) => t.includes(w)) ? "credit" : "debit";
    } else [out.amount, out.tx_type] = parseAmountWithType(r[amtC]);
    return out;
  });
}

const HEADER_ALIASES = {
  "transaction details": "narration", "withdrawal(dr)": "debit", "withdrawal (dr)": "debit", "withdrawals(dr)": "debit",
  "deposit(cr)": "credit", "deposit (cr)": "credit", "deposits(cr)": "credit",
  "ref. number": "reference", "ref number": "reference", "reference no": "reference",
};

// ── Standardise and clean (ingestion._standardize + cleaner.py) ────────────
function cleanDescription(raw) {
  if (!raw) return "";
  let c = raw.replace(/\b\d{8,}\b/g, "").replace(/\|.*$/s, "");
  c = pySplitJoin(c);
  return c ? pySlice(c, 255) : pySlice(raw, 255);
}

const NOISE = [/^opening balance$/i, /^closing balance$/i, /^brought forward$/i, /^carried forward$/i, /^balance b\/f/i,
  /^balance c\/f/i, /^total (debit|credit|transactions)/i, /^statement of account/i, /^account summary/i, /^\s*$/i];
const NORMALISE = [[/\bVIA\s+PAYSTACK\b/gi, "via Paystack"], [/\bVIA\s+FLUTTERWAVE\b/gi, "via Flutterwave"],
  [/\bPOS\s+PURCHASE\s+AT\b/gi, "POS —"], [/\bATM\s+WITHDRAWAL\s+AT\b/gi, "ATM —"], [/\bTRF\s+FROM\b/gi, "Transfer from"],
  [/\bTRF\s+TO\b/gi, "Transfer to"], [/\bNIP\s+\w+\s+TRF/gi, "NIP Transfer"], [/\bUSSD\b/gi, "USSD"], [/\s{2,}/gi, " "]];
const round2 = (x) => Math.round((x + Number.EPSILON * Math.sign(x)) * 100) / 100;

/** Rows straight from a reader to the stored shape: fingerprints, channel, merchant, cleaned and de-duplicated. */
export async function standardize(rows) {
  let out = rows.map((r) => {
    const raw = String(r.raw_desc ?? "").trim();
    let amount = Math.abs(Number(r.amount)); if (!Number.isFinite(amount)) amount = 0;
    const bal = r.balance == null || Number.isNaN(Number(r.balance)) ? null : Number(r.balance);
    return { tx_date: r.tx_date || null, description: cleanDescription(raw), raw_desc: raw, amount, tx_type: r.tx_type || "debit",
      balance: bal, channel: detectChannel(raw), merchant: extractMerchant(raw), bank: detectBank(raw),
      reference: r.reference || null, value_date: r.value_date || null };
  }).filter((r) => r.tx_date && r.amount > 0 && r.description.length > 0);
  for (const r of out) {
    const balPart = r.balance == null ? "" : r.balance.toFixed(2);
    r.fingerprint = await sha256(`${r.tx_date}|${pyFloat(r.amount)}|${pySlice(r.raw_desc, 60)}|${balPart}`);
  }
  out.forEach((r, i) => { r.line_no = i + 1; });

  // cleaner.py
  out = out.filter((r) => !NOISE.some((p) => p.test(r.description)));
  for (const r of out) {
    r.amount = round2(r.amount);
    const t = String(r.tx_type).toLowerCase().trim();
    r.tx_type = ["cr", "credit", "deposit", "in"].includes(t) ? "credit" : "debit";
    if (r.balance != null) r.balance = round2(r.balance);
    for (const [p, rep] of NORMALISE) r.description = r.description.replace(p, rep);
    r.description = r.description.trim();
  }
  out = out.filter((r) => r.amount > 0);
  const fps = new Set(), near = new Set(), kept = [];
  for (const r of out) {
    if (fps.has(r.fingerprint)) continue;
    fps.add(r.fingerprint);
    const key = `${r.tx_date}|${pyFloat(r.amount)}|${pySlice(r.description, 40).toLowerCase().trim()}`;
    if (near.has(key) && r.balance == null) continue;
    near.add(key);
    kept.push(r);
  }
  let last = null;
  for (const r of kept) { if (r.balance == null) r.balance = last; else last = r.balance; }
  for (const r of kept) { r.channel = r.channel || "Unknown"; r.merchant = r.merchant || ""; }
  return kept;
}

// ── Statement header: account, period and the bank's printed totals ───────
const META = {
  account_name: /Account\s*Name\s*:?\s*([A-Z][A-Z .'\-]+?)\s*(?:Available|Pending|Account|Total|\n|$)/i,
  account_number: /Account\s*(?:No|Number)\.?\s*:?\s*(\d{6,})/i,
  period_start: /period[:\s]+(\d{1,2}[-/][A-Za-z]{3}[-/]\d{4}|\d{1,2}[-/]\d{1,2}[-/]\d{4})\s*to/i,
  period_end: /period[:\s]+\S+\s*to\s*(\d{1,2}[-/][A-Za-z]{3}[-/]\d{4}|\d{1,2}[-/]\d{1,2}[-/]\d{4})/i,
  total_credit: /Total\s*Credit\s*:?\s*([\d,]+\.\d{2})/i,
  total_debit: /Total\s*Debit\s*:?\s*([\d,]+\.\d{2})/i,
  opening_balance: /Opening\s*Balance\s*:?\s*([\d,]+\.\d{2})/i,
  closing_balance: /Closing\s*Balance\s*:?\s*([\d,]+\.\d{2})/i,
};
const MONEY_META = new Set(["total_credit", "total_debit", "opening_balance", "closing_balance"]);
export function metaFromText(text) {
  const meta = {};
  for (const [k, re] of Object.entries(META)) {
    const m = text.match(re);
    meta[k] = m ? (MONEY_META.has(k) ? parseNaira(m[1].trim()) : m[1].trim()) : null;
  }
  return meta;
}
/** CSV exports put the account name in a header line ("Account Name:,David ..."). */
export function metaFromCsv(text) {
  const head = text.split(/\r?\n/).slice(0, 15).join("\n").replace(/,/g, " ");
  const meta = metaFromText(head);
  if (meta.account_name) meta.account_name = meta.account_name.toUpperCase();
  return meta;
}

// ── PDF: words with positions to table rows ────────────────────────────────
const DATE_CELL = /^\s*(\d{1,2}[/-][A-Za-z]{3}[/-]\d{2,4}|\d{1,2}[/-]\d{1,2}[/-]\d{2,4}|\d{4}-\d{2}-\d{2})/;
const HEADER_KEYS = ["date", "trans date", "transaction date", "value date", "posting date", "narration", "description", "details",
  "remarks", "particulars", "reference", "debit", "credit", "withdrawal", "deposit", "withdrawals", "deposits", "amount", "dr", "cr",
  "balance", "ledger balance", "closing balance", "type", "transaction type", "channel", "transaction details",
  "withdrawal(dr)", "deposit(cr)", "ref. number"];
export function isHeaderRow(cells) {
  const ne = cells.map((c) => String(c || "").trim().toLowerCase()).filter(Boolean);
  if (ne.length < 2) return false;
  const hits = ne.filter((c) => HEADER_KEYS.some((k) => c === k || c.includes(k))).length;
  return hits >= 2 && ne.some((c) => c.includes("date") && c.length <= 20);
}

/** Group positioned text items into lines (top to bottom), each a list of items left to right. */
export function toLines(items, tol = 3) {
  const sorted = items.filter((i) => i.str.trim()).sort((a, b) => a.y - b.y || a.x - b.x);
  const lines = [];
  for (const it of sorted) {
    const ln = lines.find((l) => Math.abs(l.y - it.y) <= tol);
    if (ln) { ln.items.push(it); ln.y = (ln.y * (ln.items.length - 1) + it.y) / ln.items.length; }
    else lines.push({ y: it.y, items: [it] });
  }
  for (const l of lines) l.items.sort((a, b) => a.x - b.x);
  return lines.sort((a, b) => a.y - b.y);
}
// Merge items that touch into words or phrases (pdf.js splits some runs)
function phrases(items) {
  const out = [];
  for (const it of items) {
    const p = out[out.length - 1];
    if (p && it.x - (p.x + p.w) < Math.max(1.5, it.h * 0.35)) {
      p.str += (it.x - (p.x + p.w) > it.h * 0.12 ? " " : "") + it.str; p.w = it.x + it.w - p.x;
    } else out.push({ ...it });
  }
  return out;
}
export const lineText = (l) => phrases(l.items).map((p) => p.str).join(" ").replace(/\s+/g, " ").trim();

function headerColumns(lines, i) {
  // the header can wrap onto a second line ("Withdrawal" over "(DR)")
  const first = phrases(lines[i].items);
  const next = lines[i + 1] && lines[i + 1].y - lines[i].y < 16 ? phrases(lines[i + 1].items) : [];
  const headerish = (t) => { const l = t.toLowerCase().trim(); return /^\(?(dr|cr)\)?$/.test(l) || HEADER_KEYS.includes(l) || /^(no\.?|number|date|amount|details)$/.test(l); };
  const nextIsHeaderPart = next.length > 0 && next.length <= first.length && next.every((n) => headerish(n.str));
  const cols = first.map((p) => ({ name: p.str, x0: p.x, x1: p.x + p.w }));
  if (nextIsHeaderPart) for (const n of next) {
    const c = cols.find((c) => n.x < c.x1 + 4 && n.x + n.w > c.x0 - 4);
    if (c) { c.name += (/^[(]/.test(n.str) || c.name.endsWith("(") ? "" : " ") + n.str; c.x0 = Math.min(c.x0, n.x); c.x1 = Math.max(c.x1, n.x + n.w); }
    else cols.push({ name: n.str, x0: n.x, x1: n.x + n.w });
  }
  cols.sort((a, b) => a.x0 - b.x0);
  for (const c of cols) c.name = c.name.toLowerCase().replace(/\s+/g, " ").replace(/\s*\(\s*/g, "(").replace(/\s*\)/g, ")").trim();
  return { cols, used: nextIsHeaderPart ? 2 : 1 };
}
function columnSegments(phs, cols) {
  const spans = phs.map((p) => [p.x, p.x + p.w]).sort((a, b) => a[0] - b[0]);
  const segs = [];
  for (const [a, b] of spans) {
    const last = segs[segs.length - 1];
    if (last && a <= last[1] + 1.5) last[1] = Math.max(last[1], b); else segs.push([a, b]);
  }
  // each segment takes the header it overlaps most, else the nearest header
  return segs.map(([a, b]) => {
    let best = -1, bestOv = 0;
    cols.forEach((c, i) => { const ov = Math.min(b, c.x1) - Math.max(a, c.x0); if (ov > bestOv) { bestOv = ov; best = i; } });
    if (best < 0) {
      // no header above it: columns start where their header starts, and right-aligned
      // numbers end inside their own column, so place the segment by its right edge
      best = cols.findIndex((c, i) => b - 1 >= c.x0 - 4 && (i === cols.length - 1 || b - 1 < cols[i + 1].x0 - 4));
      if (best < 0) best = colIndex(cols, { x: a, w: b - a });
    }
    return { a, b, col: best };
  });
}
function segmentColumn(segs, cols, p) {
  const cx = p.x + p.w / 2;
  const s = segs.find((g) => cx >= g.a - 0.5 && cx <= g.b + 0.5);
  return s ? s.col : colIndex(cols, p);
}
function colIndex(cols, item) {
  const cx = item.x + item.w / 2;
  for (let i = 0; i < cols.length; i++) {
    const left = i === 0 ? -Infinity : (cols[i - 1].x1 + cols[i].x0) / 2;
    const right = i === cols.length - 1 ? Infinity : (cols[i].x1 + cols[i + 1].x0) / 2;
    if (cx >= left && cx < right) return i;
  }
  return cols.length - 1;
}
const SKIP_WORDS = ["opening balance", "closing balance", "brought forward", "carried forward", "total", "sub total", "page total",
  "transaction count", "statement of account"];
const FURNITURE = /please report|discrepanc|enquir|complain|e-?mail|@|www\.|page\s*\d+\s*(of\s*\d+)?$|statement of account|available balance|pending debit/i;
const joinCell = (a, b) => (!a ? b : !b ? a : /[-/]$/.test(a) ? a + b : `${a} ${b}`);

/** Table rows from PDF pages of positioned items: [{ headers, records }] per header found. */
export function tablesFromPages(pages) {
  let cols = null, headers = null;
  const records = [];
  for (const page of pages) {
    const lines = toLines(page);
    let start = 0, found = false;
    for (let i = 0; i < lines.length; i++) {
      const cells = phrases(lines[i].items).map((p) => p.str);
      if (isHeaderRow(cells)) { const h = headerColumns(lines, i); cols = h.cols; headers = cols.map((c, j) => c.name || `_col${j}`); start = i + h.used; found = true; break; }
    }
    if (!cols) continue;
    if (!found) start = 0;
    const dateCol = cols.findIndex((c) => c.name.includes("date"));
    const rawBody = lines.slice(start).map((l) => ({ y: l.y, ph: phrases(l.items), text: lineText(l), h: Math.max(...l.items.map((i) => i.h || 8)) }))
      .filter((b) => !FURNITURE.test(b.text));
    // Column edges come from the gaps in the text: union every phrase's span, and each gap
    // between spans separates two columns. Header words are often narrower than their column.
    // only lines inside the table count: between the first and last line that starts with a date,
    // and never a sentence wider than any column (page text such as "Closing Balance: ...")
    const dated = rawBody.filter((b) => DATE_CELL.test(b.text));
    if (!dated.length) continue;
    const span = cols[cols.length - 1].x1 - cols[0].x0;
    const lo = dated[0].y - 40, hi = dated[dated.length - 1].y + 40;
    const tablePh = rawBody.filter((b) => b.y >= lo && b.y <= hi && !/:\s*[\d,]+\.\d{2}\s*$/.test(b.text) && !(/closing balance/i.test(b.text) && b.ph.length === 1))
      .flatMap((b) => b.ph).filter((p) => p.w < span * 0.6);
    const segs = columnSegments(tablePh.concat(found ? phrases(lines[start - 1].items) : []), cols);
    const body = rawBody.map((b) => {
      const cells = cols.map(() => "");
      for (const p of b.ph) { const k = segmentColumn(segs, cols, p); cells[k] = joinCell(cells[k], p.str); }
      return { ...b, cells };
    });
    const isAnchor = (b) => DATE_CELL.test(b.cells[dateCol] || "");
    const anchors = body.filter(isAnchor);
    if (!anchors.length) continue;
    // Rows are told apart by spacing: lines of one cell sit a line apart, rows have padding
    // between them. Each block of lines belongs to the date inside it, whether the narration
    // is top aligned or centred on its date.
    const gaps = body.slice(1).map((b, i) => b.y - body[i].y).filter((g) => g > 0.5);
    const leading = gaps.length ? Math.min(...gaps) : 10;
    const blocks = [];
    for (const b of body) {
      const prev = blocks[blocks.length - 1];
      if (prev && b.y - prev[prev.length - 1].y <= leading * 1.3) prev.push(b); else blocks.push([b]);
    }
    const firstY = anchors[0].y, lastY = anchors[anchors.length - 1].y, pitch = leading * 4;
    const rowsOf = new Map(anchors.map((a) => [a, a.cells.slice()]));
    const attach = (owner, b) => {
      const cells = rowsOf.get(owner);
      b.cells.forEach((c, k) => { if (c) cells[k] = owner.y > b.y ? joinCell(c, cells[k]) : joinCell(cells[k], c); });
    };
    for (const blk of blocks) {
      const own = blk.filter(isAnchor);
      for (const b of blk) {
        if (rowsOf.has(b)) continue;
        const lower = b.text.toLowerCase();
        if (SKIP_WORDS.some((w) => lower.includes(w)) && !DATE_CELL.test(b.text)) continue;
        if (b.y < firstY - pitch || b.y > lastY + pitch) continue;
        const pool = own.length ? own : anchors;
        // inside a block with several dates (no padding), a line goes to the date above it
        const owner = own.length > 1 ? ([...own].reverse().find((a) => a.y <= b.y + 1) || own[0])
          : pool.reduce((best, a) => (Math.abs(a.y - b.y) < Math.abs(best.y - b.y) ? a : best), pool[0]);
        attach(owner, b);
      }
    }
    for (const a of anchors) {
      const cells = rowsOf.get(a);
      const joined = cells.join(" ").toLowerCase();
      if (!cells.slice(0, 2).some((c) => DATE_CELL.test(c)) && SKIP_WORDS.some((w) => joined.includes(w))) continue;
      records.push(Object.fromEntries(headers.map((h, k) => [h, cells[k] ?? ""])));
    }
  }
  return headers ? { headers, records } : null;
}

// ── The line grammar (pipeline/ocr.py), used for scans and as a second PDF reader ──
const MONTHS = "jan|feb|mar|apr|may|jun|jul|aug|sep|sept|oct|nov|dec";
const DATE_RE_SRC = String.raw`(?<![\d\w])(\d{1,2}[-/ .](?:${MONTHS})[a-z]*[-/ .,]*\d{2,4}|\d{1,2}[-/.]\d{1,2}[-/.]\d{2,4}|\d{4}-\d{2}-\d{2})(?![\d])`;
const DATE_AT = new RegExp("^" + DATE_RE_SRC, "i");
const DATE_ANY = new RegExp(DATE_RE_SRC, "gi");
const AMOUNT_RE = /\(?-?(?:\d{1,3}(?:,\d{3})+|\d+)\.\d{2}\)?(?:\s?(?:DR|CR))?/gi;
const OPENING_RE = /(opening|brought forward|balance b\/?f)/i;
const CLOSING_RE = /(closing balance|carried forward|balance c\/?f)/i;
const OCR_FURNITURE = /please report|discrepanc|enquir|complain|e-?mail|@|www\.|page\s*\d+|trans\.?\s*date|value\s*date|withdrawal|deposit\s*\(|ref\.?\s*number|transaction details|statement of account|account (no|name|type)|available balance|pending debit/i;

function amt(tok) {
  const neg = tok.startsWith("(") || tok.startsWith("-");
  const v = parseNaira(tok.replace(/^\(+|\)+$/g, "").replace(/DR|CR|dr|cr/g, ""));
  return neg ? -Math.abs(v) : Math.abs(v);
}

/** Lines of text to transactions, with debit or credit read from the running balance. */
export function parseStatementLines(lines) {
  const rows = [];
  let opening = null;
  for (const raw of lines) {
    const line = String(raw).split(/\s+/).filter(Boolean).join(" ");
    if (!line) continue;
    const amounts = [...line.matchAll(AMOUNT_RE)];
    const dm = line.match(DATE_AT);
    if (OPENING_RE.test(line) && amounts.length && !dm) { opening = Math.abs(amt(amounts[amounts.length - 1][0])); continue; }
    if (CLOSING_RE.test(line) && !dm) continue;
    if (dm && amounts.length) {
      let body = line.slice(dm[0].length, amounts[0].index).replace(DATE_ANY, " ");
      let ref = null;
      const rm = body.match(/^\s*([A-Z$5]{1,3}\d{5,})\s+/);
      if (rm) { ref = rm[1].replace(/^[$5]/, "S"); body = body.slice(rm[0].length); }
      rows.push({ date: parseDate(dm[1].replace(/[.,]/g, "-")), description: body.split(/\s+/).filter(Boolean).join(" "), reference: ref,
        nums: amounts.map((a) => amt(a[0])), cont: 0 });
    } else if (OCR_FURNITURE.test(line)) continue;
    else if (rows.length && !amounts.length && rows[rows.length - 1].cont < 3) {
      const r = rows[rows.length - 1]; r.description = `${r.description} ${line}`.trim(); r.cont++;
    } else if (rows.length && amounts.length && !dm) {
      const r = rows[rows.length - 1];
      if (!r.nums.length) r.nums = amounts.map((a) => amt(a[0]));
      else r.description = `${r.description} ${line.slice(0, amounts[0].index)}`.trim();
    }
  }
  const out = [];
  let ok = 0, prev = opening;
  for (const r of rows) {
    const nums = r.nums;
    if (!nums.length) continue;
    const balance = nums.length >= 2 ? Math.abs(nums[nums.length - 1]) : null;
    const moves = (balance != null ? nums.slice(0, -1) : nums).map(Math.abs).filter((n) => n > 0);
    let amount = moves[0] || 0, type = "debit", chained = false;
    if (balance != null && prev != null) {
      const delta = round2(balance - prev);
      const m = moves.find((x) => Math.abs(Math.abs(delta) - x) < 0.011);
      if (m != null) { amount = m; type = delta > 0 ? "credit" : "debit"; chained = true; }
      else if (moves.length) type = delta > 0 ? "credit" : "debit";
    } else if (balance != null && prev == null && nums.length >= 3) {
      const dr = Math.abs(nums[nums.length - 3]), cr = Math.abs(nums[nums.length - 2]);
      [amount, type] = dr > 0 ? [dr, "debit"] : [cr, "credit"];
    }
    if (amount <= 0) { prev = balance != null ? balance : prev; continue; }
    if (chained) ok++;
    out.push({ tx_date: r.date, raw_desc: r.description, amount, tx_type: type, balance, reference: r.reference });
    prev = balance != null ? balance : prev;
  }
  const checkable = Math.max(out.length - (opening != null ? 0 : 1), 1);
  return { rows: out, quality: { rows: out.length, chain_ok: ok, chain_ratio: out.length ? Math.round((ok / checkable) * 1000) / 1000 : 0, opening_balance: opening } };
}

/** Share of rows whose balance moves by exactly their amount, for rows that carry one. */
export function chainRatio(rows) {
  let ok = 0, n = 0, prev = null;
  for (const r of rows) {
    if (r.balance == null || Number.isNaN(r.balance)) continue;
    if (prev != null) { n++; const d = round2(r.balance - prev); if (Math.abs(Math.abs(d) - r.amount) < 0.011 && (d > 0) === (r.tx_type === "credit")) ok++; }
    prev = r.balance;
  }
  return n ? ok / n : null;
}
export function totals(rows) {
  let dr = 0, cr = 0;
  for (const r of rows) if (r.tx_type === "debit") dr += r.amount; else cr += r.amount;
  return { debit: round2(dr), credit: round2(cr) };
}
export function reconciles(rows, meta) {
  if (meta?.total_debit == null || meta?.total_credit == null || !rows.length) return null;
  const t = totals(rows);
  return Math.abs(t.debit - meta.total_debit) < 0.01 && Math.abs(t.credit - meta.total_credit) < 0.01;
}
