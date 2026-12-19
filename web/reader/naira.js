// reader/naira.js: Nigerian money context, ported line for line from utils/currency.py.
// Bank detection, channel, merchant names, number and date parsing, CSV bank profiles.

/** Parse a Naira string. "₦1,234.56", "1234.56 DR". Text that is not a number gives 0, "nan" gives NaN (as Python). */
export function parseNaira(value) {
  if (value === null || value === undefined) return NaN;
  if (typeof value === "number") return value;
  let s = String(value).replace(/[₦,\s]/g, "");
  s = s.replace(/(DR|CR)$/i, "").trim();
  if (/^[+-]?nan$/i.test(s)) return NaN;
  if (/^[+-]?inf(inity)?$/i.test(s)) return s.startsWith("-") ? -Infinity : Infinity;
  if (!/^[+-]?(\d+\.?\d*|\.\d+)(e[+-]?\d+)?$/i.test(s)) return 0;
  return Number(s);
}

export const NIGERIAN_BANKS = {
  "GTBank": ["gtbank", "guaranty trust", "gtb", "0013", "058"],
  "Zenith": ["zenith", "zenith bank", "057"],
  "UBA": ["uba", "united bank for africa", "033"],
  "Access": ["access bank", "access diamond", "044"],
  "First Bank": ["first bank", "firstbank", "fbn", "011"],
  "Sterling": ["sterling bank", "232"],
  "FCMB": ["fcmb", "first city monument", "214"],
  "Stanbic": ["stanbic", "stanbic ibtc", "221"],
  "Fidelity": ["fidelity", "070"],
  "Union": ["union bank", "032"],
  "Ecobank": ["ecobank", "050"],
  "WEMA": ["wema", "035"],
  "OPay": ["opay", "o-pay", "paycom", "100004"],
  "PalmPay": ["palmpay", "palm pay", "100033"],
  "Kuda": ["kuda", "kuda bank", "090267"],
  "Moniepoint": ["moniepoint", "teamapt", "50515"],
  "Carbon": ["carbon", "one finance", "100026"],
  "Chipper": ["chipper", "chipper cash"],
  "Flutterwave": ["flutterwave", "rave"],
  "Paystack": ["paystack"],
  "VBank": ["vbank", "v bank", "090110"],
  "Brass": ["brass"],
};

export function detectBank(text) {
  const lower = String(text ?? "").toLowerCase();
  for (const [bank, kws] of Object.entries(NIGERIAN_BANKS)) if (kws.some((k) => lower.includes(k))) return bank;
  return null;
}

const CHANNEL_PATTERNS = [
  ["POS", ["pos ", "/pos/", "point of sale", "pos purchase", "debit purchase"]],
  ["ATM", ["atm ", "atm/", "cash withdrawal", "atm withdrawal"]],
  ["Transfer", ["trf", "transfer", "nip", "neft", "rtgs", "interbank", "ussd trf"]],
  ["USSD", ["ussd", "*737*", "*770*", "*919*", "*966*"]],
  ["Card Online", ["web", "online", "e-commerce", "card payment", "purchase online",
    "netflix", "spotify", "google", "apple", "amazon", "paypal"]],
  ["Mobile App", ["mobile", "app", "kuda app", "opay app", "palmpay app"]],
  ["Direct Debit", ["direct debit", "standing order", "mandate"]],
  ["Cheque", ["cheque", "check", "chq"]],
  ["Cash", ["cash deposit", "cash lodgement", "over the counter"]],
];

export function detectChannel(desc) {
  const lower = String(desc ?? "").toLowerCase();
  for (const [ch, pats] of CHANNEL_PATTERNS) if (pats.some((p) => lower.includes(p))) return ch;
  return "Bank Transfer";
}

const NARRATION_NOISE = /^(trf from|trf to|transfer from|transfer to|payment to|payment from|pos purchase at|atm withdrawal at|via|nip|neft|ussd|web purchase|internet banking|mobile banking|debit card purchase)\s*[:\-]?\s*/i;
const TRAILING_REF = /[|/\\]\s*(ref|ref#|trans|trn|rrn|session)?[\s#:]?\w{5,}.*$/i;

/** Python str.title(): a letter after a non-letter starts a word. */
export function pyTitle(s) {
  return String(s).replace(/[A-Za-z]+/g, (w) => w[0].toUpperCase() + w.slice(1).toLowerCase());
}
export const pySplitJoin = (s) => String(s ?? "").split(/\s+/).filter(Boolean).join(" ");
export const pySlice = (s, n) => Array.from(String(s ?? "")).slice(0, n).join("");

export function extractMerchant(desc) {
  const d = String(desc ?? "");
  let c = d.replace(NARRATION_NOISE, "").replace(TRAILING_REF, "");
  c = pyTitle(pySplitJoin(c));
  return c ? pySlice(c, 100) : pySlice(d, 100);
}

// CSV column profiles per bank
export const BANK_PROFILES = {
  gtbank: { bank: "GTBank", date: "Date", desc: "Details", debit: "Debit", credit: "Credit", balance: "Balance", fmt: "%d/%m/%Y" },
  zenith: { bank: "Zenith", date: "Trans. Date", desc: "Remarks", debit: "Debit", credit: "Credit", balance: "Balance", fmt: "%d-%b-%Y" },
  uba: { bank: "UBA", date: "Transaction Date", desc: "Transaction Details", amount: "Amount", type: "Transaction Type", balance: "Ledger Balance", fmt: "%Y-%m-%d" },
  access: { bank: "Access", date: "Trans Date", desc: "Narration", debit: "Withdrawals", credit: "Deposits", balance: "Balance", fmt: "%d/%m/%Y" },
  opay: { bank: "OPay", date: "Date", desc: "Remark", amount: "Amount", type: "Type", balance: "Balance", fmt: "%Y-%m-%d %H:%M:%S" },
  kuda: { bank: "Kuda", date: "Date", desc: "Description", debit: "Debit", credit: "Credit", balance: "Balance", fmt: "%d %b %Y" },
  firstbank: { bank: "First Bank", date: "Trans Date", desc: "Transaction Details", debit: "Withdrawal(DR)", credit: "Deposit(CR)", balance: "Balance", fmt: "%d-%b-%Y" },
};

export function sniffProfile(columns) {
  const set = new Set(columns.map((c) => String(c).toLowerCase().trim()));
  let best = null, bestScore = -1;
  for (const p of Object.values(BANK_PROFILES)) {
    let score = 0;
    for (const c of [p.date, p.desc, p.debit, p.credit, p.amount, p.balance]) if (c && set.has(c.toLowerCase())) score++;
    if (score > bestScore) { best = p; bestScore = score; }
  }
  return bestScore >= 2 ? best : null;
}

// ── Dates ─────────────────────────────────────────────────────────────────
const MON = { jan: 1, feb: 2, mar: 3, apr: 4, may: 5, jun: 6, jul: 7, aug: 8, sep: 9, sept: 9, oct: 10, nov: 11, dec: 12 };
const pad = (n) => String(n).padStart(2, "0");
function iso(y, m, d) {
  y = Number(y); m = Number(m); d = Number(d);
  if (y < 100) y += y < 70 ? 2000 : 1900;
  if (!(m >= 1 && m <= 12 && d >= 1 && d <= 31)) return null;
  const dt = new Date(Date.UTC(y, m - 1, d));
  if (dt.getUTCMonth() !== m - 1) return null;
  return `${y}-${pad(m)}-${pad(d)}`;
}

/** Parse a statement date to YYYY-MM-DD. Nigerian statements are day first, so 01/02/2026 is 1 February. */
export function parseDate(text) {
  const t = String(text ?? "").trim();
  if (!t || /^nan$/i.test(t)) return null;
  let m;
  if ((m = t.match(/^(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})(?:[ T].*)?$/))) return iso(m[1], m[2], m[3]);
  if ((m = t.match(/^(\d{1,2})[-/. ]+([A-Za-z]{3,9})[-/., ]+(\d{2,4})(?:\s.*)?$/))) {
    const mo = MON[m[2].toLowerCase()] || MON[m[2].toLowerCase().slice(0, 3)];
    return mo ? iso(m[3], mo, m[1]) : null;
  }
  if ((m = t.match(/^([A-Za-z]{3,9})[-/. ]+(\d{1,2}),?[-/. ]+(\d{4})/))) {
    const mo = MON[m[1].toLowerCase().slice(0, 3)];
    return mo ? iso(m[3], mo, m[2]) : null;
  }
  if ((m = t.match(/^(\d{1,2})[-/.](\d{1,2})[-/.](\d{2,4})(?:\s.*)?$/))) {
    // day first unless that is impossible
    return iso(m[3], m[2], m[1]) || iso(m[3], m[1], m[2]);
  }
  return null;
}
