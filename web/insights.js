// insights.js: month pace, a money health score and subscriptions. Pure logic, no DOM.
// Tested with `node --test tests/web/insights.test.mjs`.
//
// The old Python forecaster projected a positive month end while spending exceeded income,
// because it extrapolated the running balance as a straight line. The pace here works on
// spending instead: what is spent so far, plus the usual daily spend for the days the
// statement has not reached yet, plus repeat payments that normally land later in the month.

import { monthTotals, monthOf, SPEND_GROUPS } from "./calc.js";
import { cashAt } from "./invest.js";

const daysIn = (m) => { const [y, mo] = m.split("-").map(Number); return new Date(Date.UTC(y, mo, 0)).getUTCDate(); };
const dayOf = (d) => Number(String(d).slice(8, 10));
// Lines that do not repeat daily: rent, loans, savings and anything big
const LUMPY = new Set(["rent", "loan_repayment", "subscriptions", "app_store", "utilities", "giving"]);

/**
 * How the month is going.
 * covered: the last day the statements reach in this month. complete: the month is over in the data.
 * projected: likely spend by month end. Returns nulls when there is nothing to go on.
 */
export function pace(tx, env, budgets, month, skip = [], months = []) {
  const m = monthTotals(tx, env, budgets, month, skip);
  const lines = m.lines;
  const total = daysIn(month);
  if (!lines.length) return { ...base(m), covered: 0, total, complete: false, projected: null };
  const covered = Math.max(...lines.map((t) => dayOf(t.tx_date)));
  const later = months.some((x) => x > month);
  const complete = later || covered >= total - 1;
  if (complete) return { ...base(m), covered, total, complete: true, projected: m.spent, daily: m.spent / total };

  // everyday spending so far, without lumpy lines and without single lines over 15% of the month
  let everyday = 0;
  for (const t of lines) {
    if (t.tx_type !== "debit" || !env[t.envelope] || !SPEND_GROUPS.includes(env[t.envelope].grp)) continue;
    if (LUMPY.has(t.envelope) || Number(t.amount) > m.spent * 0.15) continue;
    everyday += Number(t.amount);
  }
  const daily = everyday / covered;
  // repeat payments seen last month after this day, not yet seen this month
  const prev = months[months.indexOf(month) - 1];
  let upcoming = 0;
  const upcomingList = [];
  if (prev) {
    const seen = new Set(lines.filter((t) => t.recurring_group).map((t) => t.recurring_group));
    for (const t of tx) {
      if (monthOf(t.tx_date) !== prev || !t.is_recurring || !t.recurring_group || t.tx_type !== "debit") continue;
      if (seen.has(t.recurring_group) || dayOf(t.tx_date) <= covered) continue;
      if (!env[t.envelope] || !SPEND_GROUPS.includes(env[t.envelope].grp)) continue;
      seen.add(t.recurring_group);
      upcoming += Number(t.amount);
      upcomingList.push({ name: t.recurring_group, amount: Number(t.amount), day: dayOf(t.tx_date) });
    }
  }
  const projected = m.spent + daily * (total - covered) + upcoming;
  return { ...base(m), covered, total, complete: false, daily, upcoming, upcomingList, projected };
}
const base = (m) => ({ spent: m.spent, plan: m.plan, income: m.income });

const clamp = (x, a = 0, b = 1) => Math.min(b, Math.max(a, x));

/**
 * A 0 to 100 score from five things a planner would check. Each part says what it measured
 * and how to gain points, so the number is never a mystery.
 */
export function healthScore(tx, env, budgets, months, skip = [], holdingsValue = 0) {
  const recent = months.slice(-3);
  if (!recent.length) return null;
  const rows = recent.map((m) => monthTotals(tx, env, budgets, m, skip));
  const sum = (k) => rows.reduce((s, r) => s + r[k], 0);
  const income = sum("income"), spent = sum("spent"), saved = sum("saved");
  const wants = rows.reduce((s, r) => s + r.byGroup.wants, 0), debt = rows.reduce((s, r) => s + r.byGroup.debt, 0);
  const plan = sum("plan");
  const avgSpend = spent / rows.length;
  const cash = cashAt(tx, recent[recent.length - 1]) || 0;
  const buffer = avgSpend > 0 ? (cash + holdingsValue) / avgSpend : 0;
  const rate = income > 0 ? (income - spent) / income : 0;

  const parts = [
    { key: "save", label: "Saving rate", max: 30, pts: 30 * clamp(rate / 0.2),
      value: income > 0 ? `${Math.round(rate * 100)}% of money in kept` : "No income recorded",
      tip: rate >= 0.2 ? "Above the 20% mark. Keep it." : "Aim to keep 20% of what comes in. The biggest wants line is the usual place to find it." },
    { key: "plan", label: "Sticking to the plan", max: 25, pts: plan > 0 ? 25 * clamp(1 - Math.max(0, spent / plan - 1) * 2.5) : 0,
      value: plan > 0 ? `${Math.round((spent / plan) * 100)}% of plan used` : "No plan set",
      tip: plan > 0 ? (spent <= plan ? "Within plan over the last three months." : "Over plan. Check which category ran over on Home.") : "Set monthly targets in Budgets to score this." },
    { key: "buffer", label: "Safety buffer", max: 25, pts: 25 * clamp(buffer / 3),
      value: avgSpend > 0 ? `${buffer.toFixed(1)} months of spending` : "Not enough data",
      tip: buffer >= 3 ? "Three months or more put aside. Solid." : "Build cash and easy-to-sell savings up to three months of spending." },
    { key: "debt", label: "Debt load", max: 10, pts: income > 0 ? 10 * clamp(1 - Math.max(0, debt / income - 0.1) / 0.25) : 10,
      value: income > 0 ? `${Math.round((debt / income) * 100)}% of money in` : "No income recorded",
      tip: debt / Math.max(income, 1) <= 0.1 ? "Loan repayments are small next to income." : "Repayments above 10% of income squeeze everything else." },
    { key: "wants", label: "Wants share", max: 10, pts: spent > 0 ? 10 * clamp(1 - Math.max(0, wants / spent - 0.3) / 0.3) : 10,
      value: spent > 0 ? `${Math.round((wants / spent) * 100)}% of spending` : "No spending",
      tip: wants / Math.max(spent, 1) <= 0.3 ? "Wants are in proportion." : "Wants are over 30% of spending. Food delivery and random transfers are the usual culprits." },
  ];
  for (const p of parts) p.pts = Math.round(p.pts);
  const score = parts.reduce((s, p) => s + p.pts, 0);
  const grade = score >= 80 ? "Strong" : score >= 60 ? "Steady" : score >= 40 ? "Stretched" : "Under strain";
  return { score, grade, parts, months: recent.length, saved, rate, buffer };
}

/**
 * A readable payee from a bank narration: "FIP:MB:CTI/FAIRMONEY MFB/LOAN REPAY" is "Fairmoney Mfb",
 * "POS TRAN-SHOPRITE LEKKI MALL LAGOS" is "Shoprite Lekki Mall Lagos".
 */
export function payee(desc) {
  let d = String(desc || "").replace(/\bRef\d+\b/gi, " ").trim();
  d = d.replace(/^(fip|uip|cip|iip|nip)[:/]\s*(mb:)?\s*(cti\/)?/i, "").replace(/^pos\s*tran-?\s*/i, "")
    .replace(/^(web|online)\s*purchase\s*/i, "").replace(/^fbn\//i, "").replace(/^bap:cd\/[^/]*\//i, "");
  const part = d.split("/").map((x) => x.trim()).filter(Boolean)[0] || d;
  const nice = part.replace(/\s+/g, " ").toLowerCase().replace(/(^|\s)([a-z])/g, (m, s, c) => s + c.toUpperCase());
  return nice.length > 38 ? nice.slice(0, 36).trim() + "…" : nice;
}

/** Repeat payments (subscriptions, standing transfers) with their usual amount and last date. */
export function subscriptions(tx, env) {
  const g = {};
  for (const t of tx) {
    if (!t.is_recurring || !t.recurring_group || t.tx_type !== "debit") continue;
    const k = payee(t.description || t.raw_description) || t.recurring_group;
    (g[k] ||= []).push(t);
  }
  return Object.entries(g).map(([name, ts]) => {
    ts.sort((a, b) => (a.tx_date < b.tx_date ? -1 : 1));
    const last = ts[ts.length - 1];
    return { name, count: ts.length, amount: Number(last.amount), last: last.tx_date, envelope: last.envelope,
      group: env[last.envelope]?.grp || "wants" };
  }).sort((a, b) => b.amount - a.amount);
}
