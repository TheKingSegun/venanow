// invest.js: investment values, gain or loss, net worth by month and the
// net worth projection. Pure functions, no DOM. Tested in tests/web/invest.test.mjs.
//
// A holding is one of four kinds:
//   ngx      Nigerian shares: units x latest NGX price
//   usd      dollar assets (Risevest, Bamboo, US shares): last stated USD value x USD/NGN
//   fixed    T-bills, bonds, fixed deposits: principal plus simple interest to maturity
//   savings  savings and money market funds: last stated balance plus interest since
// Entries are the history of a holding: contributions (money in), withdrawals,
// value readings (from a screenshot, a statement or typed in) and, for shares, units.

export const KINDS = {
  savings: { name: "Savings and money market", currency: "NGN" },
  ngx: { name: "Nigerian shares", currency: "NGN" },
  usd: { name: "Dollar assets", currency: "USD" },
  fixed: { name: "T-bills, bonds and deposits", currency: "NGN" },
};

/** Default yearly returns for the projection, all editable. Checked 10 Dec 2026. */
export const DEFAULT_ASSUMPTIONS = {
  savings: 16,        // money market funds sit a little under T-bills
  ngx: 15,            // long-run guess for Nigerian shares; volatile
  usd_return: 7,      // dollar assets in dollars
  naira_fall: 8,      // yearly fall in the naira against the dollar
  fixed: 17.75,       // 364-day T-bill stop rate, 9 Dec 2026 auction
  inflation: 14.06,   // Nigeria headline inflation, October 2026 (CBN)
  invest_share: null, // share of monthly saving that goes into investments; null = from history
};

const DAY = 86400000;
const toDate = (d) => new Date(String(d).slice(0, 10) + "T00:00:00Z");
const days = (a, b) => Math.max(0, (toDate(b) - toDate(a)) / DAY);
export const monthEnd = (m) => { const [y, mo] = m.split("-").map(Number); return new Date(Date.UTC(y, mo, 0)).toISOString().slice(0, 10); };
export const addMonths = (m, n) => { const [y, mo] = m.split("-").map(Number); const d = new Date(Date.UTC(y, mo - 1 + n, 1)); return d.toISOString().slice(0, 7); };

/** Latest quote on or before a date. quotes: [{symbol, quote_date, price}] */
export function priceAt(quotes, symbol, date) {
  let best = null;
  for (const q of quotes) if (q.symbol === symbol && q.quote_date <= date && (!best || q.quote_date > best.quote_date)) best = q;
  return best ? Number(best.price) : null;
}
export function fxAt(rates, date) {
  let best = null;
  for (const r of rates) if (r.rate_date <= date && (!best || r.rate_date > best.rate_date)) best = r;
  return best ? Number(best.rate) : null;
}

/**
 * Contributions found in bank statements: money out whose narration contains the
 * holding's match text. Each becomes a contribution in naira on its date.
 */
export function statementContributions(h, tx) {
  const m = String(h.match_text || "").trim().toLowerCase();
  if (m.length < 3) return [];
  return tx.filter((t) => String(t.raw_description || t.description || "").toLowerCase().includes(m))
    .map((t) => ({ id: "s-" + t.id, holding_id: h.id, entry_date: t.tx_date, kind: t.tx_type === "debit" ? "contribution" : "withdrawal",
      amount: Number(t.amount), currency: "NGN", source: "statement", transaction_id: t.id }));
}

/**
 * Value and money put in for one holding at a date, in naira.
 * Returns { value, invested, gain, gainPct, native, estimated, priceDate } or null before it existed.
 */
export function holdingAt(h, entries, date, market = {}) {
  const quotes = market.quotes || [], rates = market.fx || [];
  const es = entries.filter((e) => e.holding_id === h.id && e.entry_date <= date).sort((a, b) => (a.entry_date < b.entry_date ? -1 : 1));
  if (!es.length) return null;
  const fxNow = fxAt(rates, date) || Number(h.fx_fallback) || 0;
  // Money put in, in naira (dollar contributions use the rate on their day if known)
  let invested = 0;
  for (const e of es) {
    if (e.kind !== "contribution" && e.kind !== "withdrawal") continue;
    const sign = e.kind === "contribution" ? 1 : -1;
    const ngn = e.currency === "USD" ? Number(e.amount) * (Number(e.fx_rate) || fxAt(rates, e.entry_date) || fxNow) : Number(e.amount);
    invested += sign * ngn;
  }
  // A holding that starts with a balance (an account opened before tracking began) has that
  // balance as its opening money in; otherwise all of it would look like profit.
  const firstValue = es.find((e) => e.kind === "value");
  if (firstValue && !es.some((e) => (e.kind === "contribution" || e.kind === "withdrawal") && e.entry_date <= firstValue.entry_date)) {
    invested += firstValue.currency === "USD" ? Number(firstValue.amount) * (fxAt(rates, firstValue.entry_date) || fxNow) : Number(firstValue.amount);
  }
  let value = 0, native = 0, estimated = false, priceDate = null;

  if (h.kind === "ngx") {
    const units = es.reduce((s, e) => s + (e.kind === "contribution" ? 1 : e.kind === "withdrawal" ? -1 : 0) * (Number(e.units) || 0), 0);
    let price = priceAt(quotes, h.symbol, date);
    if (price == null) { price = units ? invested / units : 0; estimated = true; }
    else priceDate = quotes.filter((q) => q.symbol === h.symbol && q.quote_date <= date).map((q) => q.quote_date).sort().pop();
    value = units * price; native = value;
  } else {
    // last value reading, then flows after it
    const lastV = [...es].reverse().find((e) => e.kind === "value");
    const since = lastV ? lastV.entry_date : es[0].entry_date;
    let base = lastV ? Number(lastV.amount) : 0;
    const flowCur = (e) => (h.kind === "usd" ? (e.currency === "USD" ? Number(e.amount) : Number(e.amount) / (Number(e.fx_rate) || fxAt(rates, e.entry_date) || fxNow || 1)) : Number(e.amount));
    const after = es.filter((e) => (e.kind === "contribution" || e.kind === "withdrawal") && (!lastV || e.entry_date > lastV.entry_date));
    if (h.kind === "fixed") {
      // simple interest on each deposit to the earlier of the date and maturity
      const end = h.maturity_date && h.maturity_date < date ? h.maturity_date : date;
      const rate = (Number(h.rate_pct) || 0) / 100;
      const grow = (amt, from) => amt * (1 + rate * days(from, end) / 365);
      native = lastV ? grow(base, lastV.entry_date) : 0;
      for (const e of after) native += (e.kind === "contribution" ? 1 : -1) * grow(Number(e.amount), e.entry_date);
      estimated = true;
    } else if (h.kind === "savings") {
      const rate = (Number(h.rate_pct) || 0) / 100;
      const grow = (amt, from) => amt * Math.pow(1 + rate / 365, days(from, date));
      native = grow(base, since);
      for (const e of after) native += (e.kind === "contribution" ? 1 : -1) * grow(Number(e.amount), e.entry_date);
      estimated = !lastV || lastV.entry_date < date;
    } else { // usd
      native = base;
      for (const e of after) native += (e.kind === "contribution" ? 1 : -1) * flowCur(e);
      estimated = !lastV || after.length > 0;
    }
    value = h.kind === "usd" ? native * fxNow : native;
  }
  const gain = value - invested;
  return { value, invested, gain, gainPct: invested > 0 ? gain / invested : null, native, estimated, priceDate };
}

/** Totals across holdings at a date. */
export function portfolioAt(holdings, entries, date, market) {
  let value = 0, invested = 0;
  const rows = [];
  for (const h of holdings) {
    const r = holdingAt(h, entries, date, market);
    if (!r) continue;
    rows.push({ h, ...r });
    value += r.value; invested += r.invested;
  }
  return { value, invested, gain: value - invested, gainPct: invested > 0 ? (value - invested) / invested : null, rows };
}

/** Cash at the end of a month: the last statement balance of each account, summed. */
export function cashAt(tx, month) {
  const end = monthEnd(month), last = {};
  for (const t of tx) {
    if (t.balance == null || t.tx_date > end) continue;
    const k = t.account_id || "x", cur = last[k];
    if (!cur || t.tx_date > cur.tx_date || (t.tx_date === cur.tx_date && (t.statement_line || 0) > (cur.statement_line || 0))) last[k] = t;
  }
  const vals = Object.values(last);
  return vals.length ? vals.reduce((s, t) => s + Number(t.balance), 0) : null;
}

/** Net worth for each month: cash in the accounts plus investments at month end. */
export function netWorthSeries(months, tx, holdings, entries, market) {
  return months.map((m) => {
    const cash = cashAt(tx, m) || 0;
    const p = portfolioAt(holdings, entries, monthEnd(m), market);
    return { month: m, cash, invest: p.value, invested: p.invested, total: cash + p.value };
  });
}

const median = (a) => { if (!a.length) return 0; const s = [...a].sort((x, y) => x - y), i = Math.floor(s.length / 2); return s.length % 2 ? s[i] : (s[i - 1] + s[i]) / 2; };

/**
 * Saving pattern from the last six months of statements.
 * saving = money in (income) - spending (needs, wants, debt). The median is used so a bonus
 * month or a one-off splurge does not dominate. invested = what went to savings and investments.
 */
export function savingPattern(tx, env, months) {
  const recent = months.slice(-6), saves = [], into = [];
  for (const m of recent) {
    let inc = 0, spend = 0, inv = 0;
    for (const t of tx) {
      if (!String(t.tx_date).startsWith(m)) continue;
      const e = env[t.envelope]; if (!e) continue;
      if (t.tx_type === "credit" && e.grp === "income") inc += Number(t.amount);
      if (t.tx_type === "debit" && ["needs", "wants", "debt"].includes(e.grp)) spend += Number(t.amount);
      if (t.tx_type === "debit" && e.grp === "savings") inv += Number(t.amount);
    }
    saves.push(inc - spend); into.push(inv);
  }
  const saving = median(saves), invested = median(into);
  return { months: recent.length, saving, invested, investShare: saving > 0 ? Math.min(1, Math.max(0, invested / saving)) : 0, perMonth: saves };
}

/** Blended yearly return of the current portfolio, weighted by value. */
export function blendedReturn(rows, a) {
  const usd = (1 + a.usd_return / 100) * (1 + a.naira_fall / 100) - 1;
  const rateOf = (r) => r.h.kind === "usd" ? usd * 100 : r.h.kind === "fixed" ? (Number(r.h.rate_pct) || a.fixed) : r.h.kind === "savings" ? (Number(r.h.rate_pct) || a.savings) : a.ngx;
  const tot = rows.reduce((s, r) => s + Math.max(0, r.value), 0);
  if (!tot) return a.savings;
  return rows.reduce((s, r) => s + Math.max(0, r.value) * rateOf(r), 0) / tot;
}

/**
 * Project net worth month by month.
 * start: { month, cash, invest }; pattern: savingPattern(); a: assumptions;
 * outflows: [{ month, amount }] known big payments from savings (rent).
 * Returns months with base, low and high, in naira of the day and in today's money.
 */
export function project(start, pattern, a, horizon, outflows = [], blended = a.savings) {
  const share = a.invest_share != null ? a.invest_share : pattern.investShare;
  const scen = { base: [1, 0], low: [0.8, -4], high: [1.2, 4] };
  const out = [];
  const state = Object.fromEntries(Object.keys(scen).map((k) => [k, { cash: start.cash, inv: start.invest }]));
  for (let i = 1; i <= horizon; i++) {
    const m = addMonths(start.month, i), row = { month: m };
    const out_m = outflows.filter((o) => o.month === m).reduce((s, o) => s + o.amount, 0);
    for (const [k, [sm, dr]] of Object.entries(scen)) {
      const s = state[k], r = Math.pow(1 + Math.max(-50, blended + dr) / 100, 1 / 12) - 1;
      const save = pattern.saving * sm;
      s.inv = s.inv * (1 + r) + Math.max(0, save) * share;
      s.cash = s.cash + save - Math.max(0, save) * share;
      // big payments come out of investments first (rent is paid from savings), then cash
      const fromInv = Math.min(out_m, Math.max(0, s.inv));
      s.inv -= fromInv; s.cash -= out_m - fromInv;
      row[k] = s.cash + s.inv;
    }
    const deflate = Math.pow(1 + a.inflation / 100, i / 12);
    row.baseReal = row.base / deflate; row.lowReal = row.low / deflate; row.highReal = row.high / deflate;
    out.push(row);
  }
  return out;
}

/** Rent payments due within the horizon, when rent is paid from savings. */
export function rentOutflows(settings, fromMonth, horizon) {
  const per = { monthly: 1, quarterly: 3, biannual: 6, yearly: 12 }[settings.rent_frequency];
  if (!per || settings.rent_paid_from !== "savings" || !settings.rent_amount || !settings.rent_next_due) return [];
  const out = [];
  let m = String(settings.rent_next_due).slice(0, 7);
  const last = addMonths(fromMonth, horizon);
  while (m <= last) { if (m > fromMonth) out.push({ month: m, amount: Number(settings.rent_amount) }); m = addMonths(m, per); }
  return out;
}
