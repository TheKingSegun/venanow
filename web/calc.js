// calc.js: pure money logic, no DOM. Tested with `node --test web/calc.test.mjs`.

export const SPEND_GROUPS = ["needs", "wants", "debt"];
export const GROUP_NAMES = {
  needs: "Needs", wants: "Wants", debt: "Debt", savings: "Savings",
  transfer: "Own transfers", work: "Work (claimable)", pass_through: "Pass-through", income: "Income",
};
export const SYMBOLS = { NGN: "₦", GHS: "GH₵", KES: "KSh", ZAR: "R", USD: "$", GBP: "£", EUR: "€" };

export const monthOf = (d) => String(d).slice(0, 7);

export function monthLabel(m, style = "long") {
  const [y, mo] = m.split("-").map(Number);
  const d = new Date(Date.UTC(y, mo - 1, 1));
  return d.toLocaleDateString("en-GB", style === "long" ? { month: "long", year: "numeric", timeZone: "UTC" }
                                                         : { month: "short", timeZone: "UTC" });
}

export function money(v, cur = "NGN") {
  const sym = SYMBOLS[cur] ?? cur + " ";
  const n = Math.round(Number(v) || 0);
  return (n < 0 ? "-" : "") + sym + Math.abs(n).toLocaleString("en-NG");
}

export function shortMoney(v, cur = "NGN") {
  const sym = SYMBOLS[cur] ?? cur + " ";
  const n = Number(v) || 0, a = Math.abs(n), s = n < 0 ? "-" : "";
  if (a >= 1e6) return s + sym + trim(a / 1e6, a >= 1e8 ? 0 : a >= 1e7 ? 1 : 2) + "m";
  if (a >= 1e3) return s + sym + trim(a / 1e3, a >= 1e5 ? 0 : 1) + "k";
  return s + sym + Math.round(a);
}
const trim = (x, dp) => x.toFixed(dp).replace(/\.0+$/, "").replace(/(\.\d*?)0+$/, "$1");

/** All months that have lines, oldest first. */
export function monthsIn(tx) {
  return [...new Set(tx.map((t) => monthOf(t.tx_date)))].sort();
}

/** The monthly target in force for an envelope in a month (latest effective_from on or before it). */
export function budgetFor(budgets, envelope, month) {
  const start = month + "-01";
  let best = null;
  for (const b of budgets) {
    if (b.envelope !== envelope || b.effective_from > start) continue;
    if (!best || b.effective_from > best.effective_from) best = b;
  }
  return best ? Number(best.monthly_amount) : 0;
}

export function isSpend(t, env) {
  const e = env[t.envelope];
  return t.tx_type === "debit" && e && SPEND_GROUPS.includes(e.grp);
}

/** Totals for one month. */
export function monthTotals(tx, env, budgets, month, skip = []) {
  const lines = tx.filter((t) => monthOf(t.tx_date) === month);
  const byEnv = {}, byGroup = { needs: 0, wants: 0, debt: 0 };
  let spent = 0, income = 0, salary = 0, saved = 0, claimable = 0;
  for (const t of lines) {
    const e = env[t.envelope], amt = Number(t.amount) || 0;
    if (!e) continue;
    if (isSpend(t, env)) {
      spent += amt; byGroup[e.grp] += amt;
      byEnv[t.envelope] = (byEnv[t.envelope] || 0) + amt;
    } else if (t.tx_type === "debit" && e.grp === "savings") saved += amt;
    else if (t.tx_type === "debit" && e.grp === "work") claimable += amt;
    if (t.tx_type === "credit" && e.grp === "income") {
      income += amt;
      if (t.envelope === "salary") salary += amt;
    }
  }
  const plan = Object.values(env)
    .filter((e) => SPEND_GROUPS.includes(e.grp) && !skip.includes(e.slug))
    .reduce((s, e) => s + budgetFor(budgets, e.slug, month), 0);
  return { month, lines, spent, plan, income, salary, saved, claimable, byEnv, byGroup };
}

/** Envelopes whose target is funded outside the spending account (rent paid from savings). */
export const planSkip = (settings = {}) => (settings.rent_paid_from === "savings" ? ["rent"] : []);

/** Spend per month for the trend chart. */
export function trend(tx, env, budgets, months, skip = []) {
  const rows = months.map((m) => monthTotals(tx, env, budgets, m, skip));
  return {
    months,
    total: rows.map((r) => r.spent),
    plan: rows.map((r) => r.plan),
    groups: Object.fromEntries(SPEND_GROUPS.map((g) => [g, rows.map((r) => r.byGroup[g])])),
    envelope: (slug) => rows.map((r) => r.byEnv[slug] || 0),
  };
}

/** The person's past answers point somewhere other than the current category. */
export const hasSuggestion = (t) => !!t.learned_envelope && t.learned_envelope !== t.envelope
  && Number(t.learned_confidence ?? 0) >= 0.3;

/** Unchecked lines VenaNow is unsure about, or where past answers disagree with the current category. */
export const needsReview = (t) => !t.reviewed_at && t.envelope_source !== "manual" && t.envelope_source !== "user"
  && (Number(t.envelope_confidence ?? 1) < 0.6 || hasSuggestion(t));

/**
 * What the learner did between two loads of the lines, leaving out the lines the
 * person acted on. `before` maps id to [envelope, source, needed review].
 *   moved:   lines put in a learned category, or returned to their original guess
 *   cleared: lines that needed checking and now don't, because answers backed them up
 */
export function learnedChanges(before, after, skip = []) {
  let moved = 0, cleared = 0;
  for (const t of after) {
    if (skip.includes(t.id)) continue;
    const b = before.get(t.id);
    if (!b) continue;
    if (b[0] !== t.envelope && (t.envelope_source === "learned" || b[1] === "learned")) moved++;
    else if (b[2] && !needsReview(t) && t.envelope_source === "learned") cleared++;
  }
  return { moved, cleared };
}

/**
 * Flags for a month. Each flag: { level: bad|warn|good, title, body, action: {label, href} }.
 * ctx: { tx, env, budgets, settings, goals, uploads, accounts, month, months, cur }
 */
export function flags(ctx) {
  const { tx, env, budgets, settings = {}, goals = [], uploads = [], month, months, cur = "NGN" } = ctx;
  const out = [];
  const skip = planSkip(settings);
  const m = monthTotals(tx, env, budgets, month, skip);
  const f = (v) => money(v, cur);
  const prev = months.filter((x) => x < month).slice(-3);
  const prevTotals = prev.map((p) => monthTotals(tx, env, budgets, p, skip));

  // Spending against plan and salary
  if (m.plan > 0 && m.spent > m.plan) {
    out.push({ level: "bad", title: `${f(m.spent - m.plan)} over your monthly plan`,
      body: `You spent ${f(m.spent)} against a plan of ${f(m.plan)}.`, action: { label: "See budgets", href: "#/budgets" } });
  }
  const base = Number(settings.base_salary) || 0;
  if (base > 0 && m.spent > base) {
    out.push({ level: "bad", title: "Spending was higher than your regular pay",
      body: `${f(m.spent)} spent against ${f(base)} take-home. The gap came from savings, a bonus or borrowing.`,
      action: { label: "See where it went", href: `#/transactions?month=${month}` } });
  }

  // Envelopes over target, biggest overrun first
  const overs = Object.entries(m.byEnv)
    .map(([slug, a]) => ({ slug, a, t: skip.includes(slug) ? 0 : budgetFor(budgets, slug, month) }))
    .filter((x) => x.t > 0 && x.a > x.t * 1.05)
    .sort((x, y) => (y.a - y.t) - (x.a - x.t));
  for (const o of overs.slice(0, 3)) {
    out.push({ level: o.a > o.t * 1.25 ? "bad" : "warn", title: `${env[o.slug].name}: ${f(o.a - o.t)} over target`,
      body: `${f(o.a)} spent, target ${f(o.t)} (${Math.round((o.a / o.t) * 100)}%).`,
      action: { label: "See these lines", href: `#/transactions?month=${month}&env=${o.slug}` } });
  }

  // Spend with no target at all
  const unplanned = Object.entries(m.byEnv)
    .filter(([slug, a]) => budgetFor(budgets, slug, month) === 0 && a >= Math.max(0.05 * m.spent, 1))
    .sort((a, b) => b[1] - a[1]);
  if (unplanned.length) {
    const names = unplanned.slice(0, 3).map(([s, a]) => `${env[s].name} ${f(a)}`).join(", ");
    out.push({ level: "warn", title: `${unplanned.length} ${unplanned.length === 1 ? "category has" : "categories have"} spending but no target`,
      body: names + ".", action: { label: "Set targets", href: "#/budgets" } });
  }

  // Spikes against the previous three months
  if (prevTotals.length) {
    const spikes = Object.entries(m.byEnv).map(([slug, a]) => {
      const avg = prevTotals.reduce((s, r) => s + (r.byEnv[slug] || 0), 0) / prevTotals.length;
      return { slug, a, avg };
    }).filter((x) => x.a >= 20000 && x.a > 1.5 * x.avg && x.a - x.avg >= 20000)
      .sort((x, y) => (y.a - y.avg) - (x.a - x.avg));
    for (const s of spikes.slice(0, 2)) {
      out.push({ level: "warn", title: `${env[s.slug].name} jumped this month`,
        body: s.avg > 0 ? `${f(s.a)}, against an average of ${f(s.avg)} over the previous ${prevTotals.length} month${prevTotals.length > 1 ? "s" : ""}.`
                        : `${f(s.a)}, with nothing in the previous ${prevTotals.length} month${prevTotals.length > 1 ? "s" : ""}.`,
        action: { label: "See these lines", href: `#/transactions?month=${month}&env=${s.slug}` } });
    }
  }

  // Balance below the floor
  const floor = Number(settings.balance_floor) || 0;
  if (floor > 0) {
    const low = m.lines.filter((t) => t.balance != null && Number(t.balance) < floor)
      .sort((a, b) => Number(a.balance) - Number(b.balance))[0];
    if (low) out.push({ level: "bad", title: `Balance fell to ${f(low.balance)}`,
      body: `Below your floor of ${f(floor)} on ${fmtDate(low.tx_date)}.`, action: { label: "See the month", href: `#/transactions?month=${month}` } });
  }

  // Rent readiness
  const rentAmt = Number(settings.rent_amount) || 0;
  if (rentAmt > 0 && settings.rent_frequency && settings.rent_frequency !== "none" && settings.rent_next_due) {
    const due = new Date(settings.rent_next_due + "T00:00:00Z");
    const now = new Date(month + "-01T00:00:00Z");
    const monthsLeft = Math.max(0, (due.getUTCFullYear() - now.getUTCFullYear()) * 12 + due.getUTCMonth() - now.getUTCMonth());
    const pot = goals.find((g) => g.goal_type === "rent_pot" && !g.is_completed);
    if (!pot) {
      out.push({ level: "warn", title: `Rent of ${f(rentAmt)} is due ${fmtDate(settings.rent_next_due)}`,
        body: "Add a rent pot goal so you can see whether you are on track.", action: { label: "Add a goal", href: "#/settings#goals" } });
    } else {
      const short = rentAmt - Number(pot.current_amount || 0);
      if (short > 0) {
        const per = monthsLeft > 0 ? short / monthsLeft : short;
        out.push({ level: monthsLeft <= 2 ? "bad" : "warn", title: `Rent pot is ${f(short)} short`,
          body: monthsLeft > 0 ? `Put aside ${f(per)} a month for ${monthsLeft} month${monthsLeft > 1 ? "s" : ""} to be ready by ${fmtDate(settings.rent_next_due)}.`
                               : `Rent is due ${fmtDate(settings.rent_next_due)}.`,
          action: { label: "Update the pot", href: "#/settings#goals" } });
      }
    }
  }

  // Data quality
  const review = m.lines.filter(needsReview).length;
  if (review) out.push({ level: "warn", title: `${review} line${review > 1 ? "s" : ""} need${review > 1 ? "" : "s"} a category check`,
    body: "VenaNow was not sure where these belong. Your answers teach it for next time.", action: { label: "Review now", href: "#/review" } });
  const bad = uploads.filter((u) => u.reconciled === false && u.period_start && monthOf(u.period_start) <= month && monthOf(u.period_end || u.period_start) >= month);
  if (bad.length) out.push({ level: "warn", title: "A statement does not add up",
    body: `${bad[0].filename}: the lines read do not match the bank's printed totals. Some lines may be missing.`,
    action: { label: "See statements", href: "#/upload" } });

  if (!out.length && m.spent > 0) out.push({ level: "good", title: "Nothing to flag this month",
    body: m.plan > 0 ? `You spent ${f(m.spent)}, ${f(m.plan - m.spent)} inside your plan.` : `You spent ${f(m.spent)}.`, action: null });
  return out;
}

export function fmtDate(d) {
  if (!d) return "";
  const x = new Date(String(d).slice(0, 10) + "T00:00:00Z");
  return x.toLocaleDateString("en-GB", { day: "numeric", month: "short", year: "numeric", timeZone: "UTC" });
}

const NOISE = /\b(TRF|TRANSFER|TRANSFERS?|NIP|FROM|FRM|TO|POS|WEB|PURCHASE|PAYMENT|PAY|REF|NGN|LAGOS|LAG|LA|NG|NGA|VIA|FIP|UIP|CIP|IIP|TXN|TXNS|MOB|MOBILE|USSD|APP|FT|THE|AND|FOR|OF|BANK|CARD|DEBIT|CREDIT|ATM|WDL|ONLINE|OUTWARD|INWARD|CHARGES?|FEE|LTD|LIMITED|PLC|KUDA|OPAY|PALMPAY|MONIEPOINT|GTB|GTBANK|ZENITH|ACCESS|UBA|FBN|FIRSTBANK|WEMA|STERLING|FCMB|FIDELITY|STANBIC|ECOBANK|POLARIS|KEYSTONE|UNION|HERITAGE|PROVIDUS|CARBON|PAGA)\b/gi;

/**
 * Text to match "similar" lines: the merchant if the narration contains it, else the longest run of
 * name-like words (up to three) that appears exactly as written in the narration, so the rule matches.
 */
export function guessMatch(t) {
  const raw = String(t.raw_description || t.description || "");
  const low = raw.toLowerCase();
  const m = String(t.merchant || "").trim();
  if (m.length >= 3 && low.includes(m.toLowerCase())) return m;
  const tokens = raw.split(/[^A-Za-z&']+/).filter(Boolean);
  let best = "";
  for (let i = 0; i < tokens.length; i++) {
    if (NOISE.test(tokens[i]) || tokens[i].length < 2) { NOISE.lastIndex = 0; continue; }
    NOISE.lastIndex = 0;
    for (let n = Math.min(3, tokens.length - i); n >= 1; n--) {
      const words = tokens.slice(i, i + n);
      if (words.some((w) => { const hit = NOISE.test(w); NOISE.lastIndex = 0; return hit; })) continue;
      const phrase = words.join(" ");
      if (phrase.length >= 3 && low.includes(phrase.toLowerCase())) { if (phrase.length > best.length) best = phrase; break; }
    }
    if (best) break;
  }
  if (best) return best;
  if (m.length >= 3) return m;
  return raw.trim().slice(0, 24);
}

/** Lines a "similar" rule would change: same direction, narration contains the text, not set by hand. */
export function similarLines(tx, t, match) {
  const m = String(match || "").trim().toLowerCase();
  if (m.length < 3) return [];
  return tx.filter((x) => x.id === t.id || (x.tx_type === t.tx_type && x.envelope_source !== "manual"
    && String(x.raw_description || x.description || "").toLowerCase().includes(m)));
}

/** Display form of a stored rule pattern (undo regex_escape). */
export const unescapeRule = (p) => String(p).replace(/\\(.)/g, "$1");

export function monthlyRent(amount, freq) {
  const div = { monthly: 1, quarterly: 3, biannual: 6, yearly: 12 }[freq];
  return div ? (Number(amount) || 0) / div : 0;
}
