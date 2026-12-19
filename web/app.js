// app.js: VenaNow web app. Reads and edits data directly in Supabase under row
// level security with the person's own sign-in. Statements are read in the browser
// (reader/) and saved with one database call; nothing is uploaded to a server to be read.

import {
  SPEND_GROUPS, GROUP_NAMES, monthOf, monthLabel, money, shortMoney, monthsIn, budgetFor, monthTotals,
  trend, flags, needsReview, hasSuggestion, learnedChanges, guessMatch, similarLines, unescapeRule, monthlyRent, fmtDate, planSkip,
} from "./calc.js";
import { lineChart, chartTable } from "./chart.js";
import { adire } from "./adire.js";
import { pace, healthScore, subscriptions } from "./insights.js";
import {
  KINDS, DEFAULT_ASSUMPTIONS, holdingAt, portfolioAt, statementContributions, netWorthSeries, savingPattern,
  blendedReturn, project, rentOutflows, fxAt, addMonths,
} from "./invest.js";

const cfg = window.VENANOW_CONFIG || {};
const app = document.getElementById("app");
const dlg = document.getElementById("dlg");

if (!cfg.supabaseUrl || !cfg.supabaseKey || !window.supabase) {
  app.innerHTML = `<div class="empty" style="margin:24px"><h2>VenaNow is not set up yet</h2>
    <p>Copy config.example.js to config.js and fill in the Supabase URL and publishable key.</p></div>`;
  throw new Error("Missing config");
}
// A cancelled or failed Google sign-in comes back with the reason in the address
const backFromSignIn = new URLSearchParams(location.hash.replace(/^#\/?/, "") + "&" + location.search.slice(1));
let signInProblem = backFromSignIn.get("error_description");

const sb = window.supabase.createClient(cfg.supabaseUrl, cfg.supabaseKey);

// Show "Continue with Google" only once Google is switched on in Supabase, so the
// button never leads to an error page. The settings endpoint is public.
const googleReady = fetch(`${cfg.supabaseUrl}/auth/v1/settings`, { headers: { apikey: cfg.supabaseKey } })
  .then((r) => (r.ok ? r.json() : {})).then((x) => !!x?.external?.google).catch(() => false);

// ── State ──────────────────────────────────────────────────────────────────
const S = {
  session: null, profile: null, settings: {}, env: {}, envList: [], tx: [], budgets: [], goals: [],
  uploads: [], rules: [], accounts: [], months: [], month: null,
  trendMode: "plan", trendPicks: [], showTable: false, txLimit: 100,
  holdings: [], entries: [], quotes: [], fx: [], investError: null,
  horizon: 36, realMoney: false, showNwTable: false, assume: { saving: null },
};
const cur = () => S.settings.currency || S.profile?.currency || "NGN";
const f = (v) => money(v, cur());
const fs = (v) => shortMoney(v, cur());

// ── Helpers ────────────────────────────────────────────────────────────────
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => [...root.querySelectorAll(sel)];

let toastTimer;
function toast(msg) {
  const t = document.getElementById("toast");
  t.textContent = msg;
  t.classList.remove("hidden");
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => t.classList.add("hidden"), 4200);
}

function errText(e) {
  const m = e?.message || String(e);
  if (/JWT|expired/i.test(m)) return "Your sign-in has expired. Sign in again.";
  if (/Failed to fetch|NetworkError/i.test(m)) return "Could not reach the server. Check your connection and try again.";
  return m;
}

async function fetchAll(make) {
  const size = 1000;
  let from = 0, out = [];
  for (;;) {
    const { data, error } = await make().range(from, from + size - 1);
    if (error) throw error;
    out = out.concat(data);
    if (data.length < size) return out;
    from += size;
  }
}

const TX_COLS = "id,account_id,upload_id,tx_date,description,raw_description,amount,tx_type,balance,merchant,channel,envelope,envelope_source,envelope_confidence,reviewed_at,statement_line,learned_envelope,learned_confidence,learned_reason,is_recurring,recurring_group";

async function loadTx() {
  S.tx = await fetchAll(() => sb.from("transactions").select(TX_COLS)
    .order("tx_date", { ascending: false }).order("statement_line", { ascending: false, nullsFirst: false }));
  S.months = monthsIn(S.tx);
  if (!S.month || !S.months.includes(S.month)) S.month = S.months[S.months.length - 1] || null;
}
async function loadEnvelopes() {
  const { data, error } = await sb.from("envelopes").select("slug,name,grp,kind,sort,owner_id").order("sort");
  if (error) throw error;
  S.envList = data;
  S.env = Object.fromEntries(data.map((e) => [e.slug, e]));
}
async function loadBudgets() {
  const { data, error } = await sb.from("envelope_budgets").select("id,envelope,monthly_amount,effective_from,note").order("effective_from");
  if (error) throw error;
  S.budgets = data;
}
async function loadRules() {
  const { data, error } = await sb.from("envelope_rules").select("id,envelope,pattern,tx_type,priority,note,created_at,min_amount,max_amount").order("priority").order("created_at");
  if (error) throw error;
  S.rules = data;
}
async function loadSettings() {
  const { data, error } = await sb.from("user_settings").select("*").maybeSingle();
  if (error) throw error;
  S.settings = data || {};
}
async function loadGoals() {
  const { data, error } = await sb.from("goals").select("*").order("created_at");
  if (error) throw error;
  S.goals = data;
}
async function loadUploads() {
  const { data, error } = await sb.from("statement_uploads")
    .select("id,filename,bank_detected,period_start,period_end,tx_count,reconciled,stated_debit,parsed_debit,stated_credit,parsed_credit,created_at,account_id")
    .order("created_at", { ascending: false });
  if (error) throw error;
  S.uploads = data;
}
async function loadAccounts() {
  const { data, error } = await sb.from("bank_accounts").select("id,bank_name,account_number,account_name");
  if (error) throw error;
  S.accounts = data;
}

async function loadInvest() {
  try {
    const [h, e, q, x] = await Promise.all([
      sb.from("holdings").select("*").order("created_at"),
      sb.from("holding_entries").select("*").order("entry_date"),
      sb.from("price_quotes").select("symbol,quote_date,price,currency").order("quote_date"),
      sb.from("fx_rates").select("pair,rate_date,rate").eq("pair", "USD/NGN").order("rate_date"),
    ]);
    for (const r of [h, e, q, x]) if (r.error) throw r.error;
    S.holdings = h.data; S.entries = e.data; S.quotes = q.data; S.fx = x.data; S.investError = null;
  } catch (err) {
    S.investError = /relation|does not exist|schema cache/i.test(err.message || "") ? "" : errText(err);
    if (S.investError === "") S.investError = "Apply it, then reload.";
  }
}

async function loadAll() {
  const { data: profile, error } = await sb.from("users").select("id,email,full_name,currency").eq("auth_id", S.session.user.id).maybeSingle();
  if (error) throw error;
  S.profile = profile;
  if (!profile) return;
  await Promise.all([loadEnvelopes(), loadBudgets(), loadRules(), loadSettings(), loadGoals(), loadUploads(), loadAccounts(), loadTx(), loadInvest()]);
}

// ── Auth ───────────────────────────────────────────────────────────────────
function renderAuth(mode = "in", note = "") {
  app.innerHTML = `
  <div class="auth">
    <section class="auth-story">${adire(6, 7, 120)}
      <a class="brand" href="#">${logo()}<b>VenaNow</b></a>
      <div>
        <h1>Know where every naira went last month.</h1>
        <ul style="margin-top:28px">
          <li>Add your bank's PDF or a photo of a printed statement. It is read on your phone, not on a server.</li>
          <li>Every line is sorted into a category you can change, once or for good.</li>
          <li>See spending month by month against the plan you set, rent included.</li>
        </ul>
      </div>
      <div class="ledger" aria-hidden="true">
        <span>POS Shoprite Lekki</span><span class="t">₦18,450</span>
        <span>Transfer to Mum</span><span class="t">₦50,000</span>
        <span>MTN data bundle</span><span class="t">₦6,000</span>
        <span>Salary</span><span class="t">+₦930,000</span>
      </div>
    </section>
    <section class="auth-form">
      <form id="auth-form" novalidate>
        <h2>${mode === "up" ? "Create your account" : mode === "reset" ? "Reset your password" : "Sign in"}</h2>
        ${note ? `<p class="small" role="status">${esc(note)}</p>` : ""}
        ${mode !== "reset" ? `<div id="google-box" class="google-box" hidden>
          <button type="button" class="btn ghost" id="google">Continue with Google</button>
          <p class="or" aria-hidden="true"><span>or with your email</span></p></div>` : ""}
        ${mode === "up" ? `<label class="field">Your name<input name="name" type="text" autocomplete="name" required></label>` : ""}
        <label class="field">Email<input name="email" type="email" autocomplete="email" required></label>
        ${mode !== "reset" ? `<label class="field">Password<input name="password" type="password" minlength="8" autocomplete="${mode === "up" ? "new-password" : "current-password"}" required>
          ${mode === "up" ? `<span class="hint">At least 8 characters.</span>` : ""}</label>` : ""}
        <p class="err" id="auth-err" role="alert"></p>
        <button class="btn" type="submit">${mode === "up" ? "Create account" : mode === "reset" ? "Send reset link" : "Sign in"}</button>
        <p class="small muted">
          ${mode === "in" ? `New here? <button type="button" class="linkish" data-mode="up">Create an account</button>.
             <br>Forgot your password? <button type="button" class="linkish" data-mode="reset">Reset it</button>.`
                          : `Have an account? <button type="button" class="linkish" data-mode="in">Sign in</button>.`}
        </p>
      </form>
    </section>
  </div>`;
  $$("[data-mode]").forEach((b) => b.addEventListener("click", () => renderAuth(b.dataset.mode)));
  if (mode !== "reset") googleReady.then((ok) => { const box = $("#google-box"); if (ok && box) box.hidden = false; });
  $("#google")?.addEventListener("click", async (ev) => {
    ev.currentTarget.disabled = true;
    // Google sends the person back here; the Supabase client reads the session from the address
    const { error } = await sb.auth.signInWithOAuth({ provider: "google", options: { redirectTo: location.origin + "/" } });
    if (error) { $("#auth-err").textContent = errText(error); ev.currentTarget.disabled = false; }
  });
  $("#auth-form").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const fd = new FormData(ev.target), err = $("#auth-err"), btn = ev.target.querySelector("button[type=submit]");
    const email = String(fd.get("email") || "").trim(), password = String(fd.get("password") || "");
    err.textContent = "";
    if (!email) { err.textContent = "Enter your email."; return; }
    btn.disabled = true;
    try {
      if (mode === "in") {
        const { error } = await sb.auth.signInWithPassword({ email, password });
        if (error) throw error;
      } else if (mode === "up") {
        if (password.length < 8) throw new Error("Use a password of at least 8 characters.");
        const { data, error } = await sb.auth.signUp({ email, password,
          options: { data: { full_name: String(fd.get("name") || "").trim() }, emailRedirectTo: location.origin } });
        if (error) throw error;
        if (!data.session) renderAuth("in", "Check your email and open the link to confirm your account, then sign in.");
      } else {
        const { error } = await sb.auth.resetPasswordForEmail(email, { redirectTo: location.origin + "/#/settings" });
        if (error) throw error;
        renderAuth("in", "If that email has an account, a reset link is on its way.");
      }
    } catch (e) {
      err.textContent = /Invalid login/i.test(e.message) ? "That email and password do not match." : errText(e);
    } finally { btn.disabled = false; }
  });
}

// ── Shell and routing ──────────────────────────────────────────────────────
// [key, label, icon, where it shows: s = sidebar, b = bottom bar]
const VIEWS = [
  ["overview", "Home", "home", "sb"],
  ["transactions", "Transactions", "list", "sb"],
  ["upload", "Add statement", "plus", "sb"],
  ["invest", "Investments", "trend", "sb"],
  ["review", "Review", "check", "s"],
  ["budgets", "Budgets", "target", "s"],
  ["settings", "Settings", "gear", "s"],
  ["more", "More", "dots", "b"],
];
const ICONS = {
  home: '<path d="M4 11l8-7 8 7v9a1 1 0 0 1-1 1h-5v-6h-4v6H5a1 1 0 0 1-1-1z"/>',
  list: '<path d="M8 6h12M8 12h12M8 18h12M4 6h.01M4 12h.01M4 18h.01"/>',
  plus: '<path d="M12 5v14M5 12h14"/>',
  trend: '<path d="M3 17l6-6 4 4 8-8M15 7h6v6"/>',
  check: '<path d="M9 11l3 3 8-8M20 12v7a1 1 0 0 1-1 1H5a1 1 0 0 1-1-1V5a1 1 0 0 1 1-1h11"/>',
  target: '<circle cx="12" cy="12" r="8"/><circle cx="12" cy="12" r="4"/><circle cx="12" cy="12" r=".5"/>',
  gear: '<circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.7 1.7 0 0 0 .3 1.8l.1.1a2 2 0 1 1-2.8 2.8l-.1-.1a1.7 1.7 0 0 0-1.8-.3 1.7 1.7 0 0 0-1 1.5V21a2 2 0 0 1-4 0v-.1a1.7 1.7 0 0 0-1.1-1.5 1.7 1.7 0 0 0-1.8.3l-.1.1a2 2 0 1 1-2.8-2.8l.1-.1a1.7 1.7 0 0 0 .3-1.8 1.7 1.7 0 0 0-1.5-1H3a2 2 0 0 1 0-4h.1a1.7 1.7 0 0 0 1.5-1.1 1.7 1.7 0 0 0-.3-1.8l-.1-.1a2 2 0 1 1 2.8-2.8l.1.1a1.7 1.7 0 0 0 1.8.3H9a1.7 1.7 0 0 0 1-1.5V3a2 2 0 0 1 4 0v.1a1.7 1.7 0 0 0 1 1.5 1.7 1.7 0 0 0 1.8-.3l.1-.1a2 2 0 1 1 2.8 2.8l-.1.1a1.7 1.7 0 0 0-.3 1.8V9a1.7 1.7 0 0 0 1.5 1H21a2 2 0 0 1 0 4h-.1a1.7 1.7 0 0 0-1.5 1z"/>',
  lock: '<rect x="5" y="11" width="14" height="9" rx="2"/><path d="M8 11V8a4 4 0 0 1 8 0v3"/>',
  alert: '<path d="M12 9v4M12 17h.01M10.3 3.9L2.4 18a2 2 0 0 0 1.7 3h15.8a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z"/>',
  dots: '<circle cx="5" cy="12" r="1.2"/><circle cx="12" cy="12" r="1.2"/><circle cx="19" cy="12" r="1.2"/>',
  up: '<path d="M7 14l5-5 5 5"/>', down: '<path d="M7 10l5 5 5-5"/>',
};
const icon = (k, cls = "ic") => `<svg class="${cls}" viewBox="0 0 24 24" aria-hidden="true" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">${ICONS[k]}</svg>`;

function route() {
  const h = location.hash.replace(/^#\/?/, "");
  const [path, qs = ""] = h.split("?");
  const [name, anchor] = path.split("#");
  return { name: VIEWS.some((v) => v[0] === name) ? name : "overview", params: new URLSearchParams(qs), anchor };
}

function toggleTheme() {
  const dark = document.documentElement.dataset.theme
    ? document.documentElement.dataset.theme === "dark"
    : matchMedia("(prefers-color-scheme: dark)").matches;
  document.documentElement.dataset.theme = dark ? "light" : "dark";
  try { localStorage.setItem("vn-theme", document.documentElement.dataset.theme); } catch { /* storage off */ }
  render();
}

function renderShell() {
  app.innerHTML = `
  <div class="shell">
    <nav class="side" aria-label="Main">
      <a class="brand" href="#/overview">${logo()}<b>VenaNow</b></a>
      <div class="nav" id="nav"></div>
      <div class="side-foot">
        <span class="muted small">${esc(S.profile?.email || "")}</span>
        <button type="button" id="theme">Switch light or dark</button>
        <button type="button" id="signout">Sign out</button>
      </div>
    </nav>
    <main class="main" id="main" tabindex="-1"></main>
    <nav class="tabbar" id="tabbar" aria-label="Main"></nav>
  </div>`;
  $("#signout").addEventListener("click", () => sb.auth.signOut());
  $("#theme").addEventListener("click", toggleTheme);
}
const logo = () => `<svg class="logo" viewBox="0 0 32 32" aria-hidden="true"><rect width="32" height="32" rx="8" fill="currentColor"/><path d="M8 9l8 15 8-15" fill="none" stroke="var(--logo-ink)" stroke-width="3.2" stroke-linecap="round" stroke-linejoin="round"/></svg>`;

function renderNav(active) {
  const pending = S.tx.filter(needsReview).length;
  const badge = (k) => (k === "review" || k === "more") && pending ? `<span class="count" aria-label="${pending} to review">${pending}</span>` : "";
  const cur = (k) => k === active || (k === "more" && ["review", "budgets", "settings", "more"].includes(active)) ? 'aria-current="page"' : "";
  $("#nav").innerHTML = VIEWS.filter((v) => v[3].includes("s")).map(([k, label, ic]) =>
    `<a href="#/${k}" ${cur(k)}>${icon(ic)}<span>${label}</span>${badge(k)}</a>`).join("");
  $("#tabbar").innerHTML = VIEWS.filter((v) => v[3].includes("b")).map(([k, label, ic]) =>
    k === "upload" ? `<a href="#/upload" class="tab-add" ${cur(k)} aria-label="Add statement">${icon("plus")}</a>`
                   : `<a href="#/${k}" ${cur(k)}>${icon(ic)}<span>${k === "overview" ? "Home" : k === "transactions" ? "Lines" : k === "invest" ? "Invest" : label}</span>${badge(k)}</a>`).join("");
}

function monthSelect(id = "month-pick") {
  if (!S.months.length) return "";
  return `<label class="sr-only" for="${id}">Month</label>
    <select id="${id}" class="select-month">${[...S.months].reverse().map((m) =>
      `<option value="${m}" ${m === S.month ? "selected" : ""}>${monthLabel(m)}</option>`).join("")}</select>`;
}
function bindMonth(id = "month-pick") {
  $("#" + id)?.addEventListener("change", (e) => { S.month = e.target.value; render(); });
}

function envOptions(selected, { includeIncome = true, tx_type } = {}) {
  const order = ["needs", "wants", "debt", "savings", "transfer", "work", "pass_through", "income"];
  return order.filter((g) => includeIncome || g !== "income").map((g) => {
    const items = S.envList.filter((e) => e.grp === g && (!tx_type || (tx_type === "credit") === (g === "income") || ["transfer", "pass_through", "work", "savings"].includes(g)));
    if (!items.length) return "";
    return `<optgroup label="${GROUP_NAMES[g]}">${items.map((e) =>
      `<option value="${e.slug}" ${e.slug === selected ? "selected" : ""}>${esc(e.name)}</option>`).join("")}</optgroup>`;
  }).join("");
}

function render() {
  if (!S.profile) {
    app.innerHTML = `<div class="empty" style="margin:24px"><h2>Your profile is being set up</h2>
      <p>Refresh in a moment. If this stays, sign out and sign in again.</p>
      <button class="btn" data-reload>Refresh</button></div>`;
    $("[data-reload]").addEventListener("click", () => location.reload());
    return;
  }
  if (!$("#main")) renderShell();
  const r = route();
  renderNav(r.name);
  const main = $("#main");
  main.dataset.view = r.name;
  ({ overview, review, transactions, budgets, upload, settings, invest, more })[r.name](main, r);
}

// A change against the month before, as a small chip: ▲ or ▼ plus words, never colour alone.
function delta(now, before, { goodWhenUp = true, label = "vs last month" } = {}) {
  if (before == null || !Number.isFinite(before)) return "";
  const d = now - before;
  if (Math.abs(d) < 1) return `<span class="delta flat">Same as last month</span>`;
  const good = (d > 0) === goodWhenUp;
  return `<span class="delta ${good ? "good" : "bad"}">${icon(d > 0 ? "up" : "down", "di")}${fs(Math.abs(d))}<span class="vs">&nbsp;${label}</span></span>`;
}

// ── Investments state helpers ──────────────────────────────────────────────
const market = () => ({ quotes: S.quotes, fx: S.fx });
const allEntries = () => S.entries.concat(S.holdings.flatMap((h) => statementContributions(h, S.tx)
  .filter((c) => !S.entries.some((e) => e.transaction_id && e.transaction_id === c.transaction_id))));
const today = () => { const d = new Date(); return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`; };
const nwMonths = () => {
  const firsts = S.months.length ? S.months : [today().slice(0, 7)];
  const out = [...firsts];
  let m = out[out.length - 1];
  while (m < today().slice(0, 7)) { m = addMonths(m, 1); out.push(m); }
  return out;
};
function netWorth() {
  const months = nwMonths();
  const entries = allEntries();
  const series = netWorthSeries(months, S.tx, S.holdings, entries, market());
  // the current month uses today's prices rather than month end
  const nowP = portfolioAt(S.holdings, entries, today(), market());
  const last = series[series.length - 1];
  last.invest = nowP.value; last.invested = nowP.invested; last.total = last.cash + nowP.value;
  return { months, series, now: nowP, entries };
}

// ── Home ───────────────────────────────────────────────────────────────────
function overview(main) {
  if (!S.months.length) {
    main.innerHTML = `<section class="band">${adire()}<div class="band-top"><h1>Welcome to VenaNow</h1></div>
      <p class="band-lead">Add a bank statement. VenaNow reads it on this device, sorts every line into a category, shows where the money went and flags what needs attention.</p>
      <p style="margin-top:20px"><a class="btn on-band" href="#/upload">Add your first statement</a></p></section>`;
    return;
  }
  const skip = planSkip(S.settings);
  const m = monthTotals(S.tx, S.env, S.budgets, S.month, skip);
  const prevM = S.months[S.months.indexOf(S.month) - 1];
  const prev = prevM ? monthTotals(S.tx, S.env, S.budgets, prevM, skip) : null;
  const nw = netWorth();
  const nwIdx = nw.months.indexOf(S.month);
  const nwNow = nw.series[nwIdx], nwPrev = nw.series[nwIdx - 1];
  const fl = flags({ tx: S.tx, env: S.env, budgets: S.budgets, settings: S.settings, goals: S.goals,
    uploads: S.uploads, month: S.month, months: S.months, cur: cur() });
  const pending = S.tx.filter(needsReview).length;
  const diff = m.plan - m.spent;
  const pct = m.plan > 0 ? Math.min(100, (m.spent / m.plan) * 100) : 0;
  const savedRate = m.income > 0 ? Math.round((m.saved / m.income) * 100) : null;
  const pc = pace(S.tx, S.env, S.budgets, S.month, skip, S.months);
  const upTo = S.months.slice(0, S.months.indexOf(S.month) + 1);
  const hs = healthScore(S.tx, S.env, S.budgets, upTo, skip, nw.now.value);
  const subs = subscriptions(S.tx, S.env);

  main.innerHTML = `
    <section class="band">${adire()}
      <div class="band-top">
        <h1 class="sr-only">Home</h1>
        ${monthSelect()}
        <a class="btn on-band ghost hide-m" href="#/upload">${icon("plus")}Add statement</a>
      </div>
      ${!S.settings.onboarded ? `<p class="band-note">Set your pay, rent and name as printed on statements so the plan and categories are right. <a href="#/settings">Open settings</a></p>` : ""}
      <div class="hero-grid">
        <div class="month-fig">
          <p class="stat-label">Spent in ${monthLabel(S.month).split(" ")[0]}${pc.complete ? "" : `, to ${ordinal(pc.covered)}`}</p>
          <p class="big">${bigMoney(m.spent)}</p>
          ${paceBlock(pc)}
        </div>
        ${hs ? `<a class="score" href="#health" aria-label="Money health ${hs.score} out of 100, ${hs.grade}">
          <svg viewBox="0 0 120 120" aria-hidden="true">
            <circle class="ring-bg" cx="60" cy="60" r="52" fill="none" stroke-width="8"/>
            <circle class="ring" cx="60" cy="60" r="52" fill="none" stroke-width="8" stroke-linecap="round"
              stroke-dasharray="${(2 * Math.PI * 52).toFixed(1)}" stroke-dashoffset="${(2 * Math.PI * 52 * (1 - hs.score / 100)).toFixed(1)}" transform="rotate(-90 60 60)"/>
            <text class="score-num" x="60" y="66" text-anchor="middle">${hs.score}</text>
            <text class="score-of" x="60" y="86" text-anchor="middle">of 100</text>
          </svg>
          <p class="score-label"><b>${hs.grade}</b>Money health, last ${hs.months} month${hs.months === 1 ? "" : "s"}</p>
        </a>` : ""}
      </div>
      <div class="stats">
        <div class="stat">
          <p class="stat-label">Money in</p><p class="stat-num">${fs(m.income)}</p>
          ${delta(m.income, prev?.income)}
        </div>
        <div class="stat">
          <p class="stat-label">Saved and invested</p><p class="stat-num">${fs(m.saved)}</p>
          ${savedRate != null ? `<span class="delta flat">${savedRate}% of money in</span>` : ""}
        </div>
        <a class="stat stat-link" href="#/invest">
          <p class="stat-label">Net worth${S.month !== today().slice(0, 7) ? `, end of ${monthLabel(S.month, "short")}` : ""}</p><p class="stat-num">${fs(nwNow?.total || 0)}</p>
          ${delta(nwNow?.total || 0, nwPrev?.total)}
        </a>
      </div>
      <div class="band-chart">
        <div class="panel-head">
          <h2 id="trend-h">Spending per month</h2>
          <div class="seg" role="group" aria-label="Show">
            <button type="button" data-tm="plan" aria-pressed="${S.trendMode === "plan"}">Total and plan</button>
            <button type="button" data-tm="groups" aria-pressed="${S.trendMode === "groups"}">By group</button>
            <button type="button" data-tm="env" aria-pressed="${S.trendMode === "env"}">Categories</button>
          </div>
        </div>
        <div id="trend-chips"></div>
        <div id="trend"></div>
        <p class="small chart-foot"><span>Needs, wants and debt. Savings and your own transfers are left out.</span>
          <button type="button" class="linkish" id="trend-table">${S.showTable ? "Hide the table" : "Show as a table"}</button></p>
        <div id="trend-tbl" ${S.showTable ? "" : "hidden"}></div>
      </div>
    </section>

    ${pending ? `<a class="review-strip" href="#/review">${icon("check")}<span><b>${pending} line${pending === 1 ? "" : "s"} to check.</b> Confirm or change their category; your answers teach VenaNow.</span><span class="go">Review</span></a>` : ""}

    <div class="grid-2">
      <section class="panel" aria-labelledby="flags-h">
        <div class="panel-head"><h2 id="flags-h">Flags</h2><span class="muted small">${fl.filter((x) => x.level !== "good").length} for ${monthLabel(S.month, "short")}</span></div>
        <ul class="flags" id="flag-list">${fl.map((x, i) => `
          <li class="flag ${x.level}" ${i >= 4 ? "hidden" : ""}>
            <span class="fi" aria-hidden="true">${x.level === "good" ? "✓" : "!"}</span>
            <div><h3><span class="sr-only">${x.level === "bad" ? "Problem: " : x.level === "warn" ? "Check: " : "Good: "}</span>${esc(x.title)}</h3>
              <p>${esc(x.body)}</p>${x.action ? `<p class="act"><a href="${x.action.href}">${esc(x.action.label)}</a></p>` : ""}</div>
          </li>`).join("") || `<li class="muted">No spending recorded for this month.</li>`}
        </ul>
        ${fl.length > 4 ? `<button type="button" class="btn ghost small" id="more-flags">Show ${fl.length - 4} more</button>` : ""}
      </section>
      <section class="panel" aria-labelledby="where-h">
        <div class="panel-head"><h2 id="where-h">Where it went</h2><span class="muted small">Tick marks the target</span></div>
        ${whereItWent(m, skip)}
      </section>
    </div>
    <div class="grid-2">
      ${hs ? `<section class="panel" id="health" aria-labelledby="health-h">
        <div class="panel-head"><h2 id="health-h">Money health: ${hs.score}</h2><span class="muted small">Last ${hs.months} month${hs.months === 1 ? "" : "s"} of statements</span></div>
        <ul class="parts">${hs.parts.map((p) => `<li class="part">
          <h3>${esc(p.label)}</h3><span class="pts">${p.pts}<small> of ${p.max}</small></span>
          <span class="seg-track" aria-hidden="true"><i style="width:${(p.pts / p.max) * 100}%"></i></span>
          <p><span>${esc(p.value)}.</span> ${esc(p.tip)}</p></li>`).join("")}</ul>
      </section>` : ""}
      <section class="panel" aria-labelledby="subs-h">
        <div class="panel-head"><h2 id="subs-h">Repeat payments</h2><span class="muted small">${subs.length ? `About ${fs(subs.reduce((t, x) => t + x.amount, 0))} a cycle` : ""}</span></div>
        ${subs.length ? `<ul class="subs">${subs.slice(0, 8).map((x) => `<li><b>${esc(x.name)}</b><span class="fig">${f(x.amount)}</span>
          <span class="sub">${x.count} payment${x.count === 1 ? "" : "s"}, last on ${fmtDate(x.last)}${S.env[x.envelope] ? `, ${esc(S.env[x.envelope].name)}` : ""}</span></li>`).join("")}</ul>`
          : `<p class="muted">Subscriptions and standing payments show here once a statement has two of the same payment a regular gap apart.</p>`}
      </section>
    </div>
    ${goalsBlock()}`;

  bindMonth();
  $$("[data-tm]").forEach((b) => b.addEventListener("click", () => { S.trendMode = b.dataset.tm; render(); }));
  $("#trend-table").addEventListener("click", () => { S.showTable = !S.showTable; render(); });
  $("#more-flags")?.addEventListener("click", (e) => { $$("#flag-list [hidden]").forEach((li) => li.hidden = false); e.target.remove(); });
  drawTrend();
}

const ordinal = (n) => n + (n % 10 === 1 && n !== 11 ? "st" : n % 10 === 2 && n !== 12 ? "nd" : n % 10 === 3 && n !== 13 ? "rd" : "th");
// The headline figure: currency sign set small and raised, digits in Fraunces
function bigMoney(v) {
  const t = f(v), i = t.search(/\d/);
  return `<span class="cur">${esc(t.slice(0, i).replace("-", ""))}</span>${t.startsWith("-") ? "-" : ""}${esc(t.slice(i))}`;
}
function paceBlock(pc) {
  const plan = pc.plan, scale = Math.max(plan, pc.projected || 0, pc.spent) * 1.04 || 1;
  const w = (x) => `${Math.min(100, (x / scale) * 100).toFixed(2)}%`;
  const ahead = !pc.complete && pc.projected > pc.spent;
  const over = plan > 0 && pc.spent > plan;
  let words;
  if (!plan) words = pc.complete ? `No plan set for this month. <a href="#/budgets">Set monthly targets</a> to see the pace.`
    : `On course for about <b class="warn">${fs(pc.projected)}</b> by month end. <a href="#/budgets">Set a plan</a> to compare.`;
  else if (pc.complete) words = over ? `<b class="bad">${f(pc.spent - plan)} over</b> the ${fs(plan)} plan.` : `<b>${f(plan - pc.spent)} under</b> the ${fs(plan)} plan.`;
  else {
    const gap = pc.projected - plan;
    words = `At this pace about <b class="${gap > 0 ? "bad" : "warn"}">${fs(pc.projected)}</b> by the ${ordinal(pc.total)}, ${gap > 0 ? `<b class="bad">${fs(gap)} over</b>` : `${fs(-gap)} under`} the ${fs(plan)} plan.`
      + (pc.upcoming > 0 ? ` That counts ${fs(pc.upcoming)} of repeat payments that usually land later.` : "");
  }
  return `<div class="pace">
    <div class="pace-track" role="img" aria-label="${esc(words.replace(/<[^>]+>/g, ""))}">
      ${ahead ? `<span class="ahead" style="left:${w(pc.spent)};width:calc(${w(pc.projected)} - ${w(pc.spent)})"></span>` : ""}
      <span class="so-far ${over ? "over" : ""}" style="width:${w(pc.spent)}"></span>
      ${plan ? `<span class="plan-tick" style="left:calc(${w(plan)} - 1px)"></span>` : ""}
    </div>
    <p class="pace-words">${words}</p></div>`;
}

function whereItWent(m, skip) {
  const rows = Object.entries(m.byEnv).map(([slug, a]) => ({ slug, a, t: skip.includes(slug) ? 0 : budgetFor(S.budgets, slug, S.month) }))
    .sort((x, y) => y.a - x.a);
  if (!rows.length) return `<p class="muted">No spending this month.</p>`;
  const max = Math.max(...rows.map((r) => Math.max(r.a, r.t)));
  return `<ul class="bars">${rows.slice(0, 10).map((r) => {
    const over = r.t > 0 && r.a > r.t;
    return `<li class="bar-row">
      <a class="name" href="#/transactions?month=${S.month}&env=${r.slug}">${esc(S.env[r.slug]?.name || r.slug)}</a>
      <span class="val">${f(r.a)}${over ? ` <span class="over">${icon("up", "di")}${fs(r.a - r.t)}</span>` : ""}</span>
      <span class="bar-track" title="${esc(S.env[r.slug]?.name)}: ${f(r.a)}${r.t ? ` of ${f(r.t)}` : ", no target"}">
        <span class="bar-fill ${over ? "is-over" : ""}" style="width:${(r.a / max) * 100}%"></span>
        ${r.t ? `<span class="bar-target" style="left:calc(${(r.t / max) * 100}% - 1px)"></span>` : ""}
      </span>
    </li>`;
  }).join("")}</ul>${rows.length > 10 ? `<p class="small muted" style="margin-top:14px">${rows.length - 10} smaller ${rows.length - 10 === 1 ? "category" : "categories"}. <a href="#/transactions?month=${S.month}">See all lines</a></p>` : ""}`;
}

function goalsBlock() {
  const open = S.goals.filter((g) => !g.is_completed);
  if (!open.length) return "";
  return `<section class="panel" style="margin-top:20px" aria-labelledby="goals-h">
    <div class="panel-head"><h2 id="goals-h">Goals</h2><a class="small" href="#/settings#goals">Edit goals</a></div>
    <div class="meters">${open.map((g) => {
      const pct = g.target_amount > 0 ? Math.min(100, (g.current_amount / g.target_amount) * 100) : 0;
      return `<div class="meter"><h3><span>${esc(g.name)}</span><span class="muted">${Math.round(pct)}%</span></h3>
        <div class="track" role="progressbar" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${Math.round(pct)}" aria-label="${esc(g.name)}"><div class="fill" style="width:${pct}%"></div></div>
        <p>${f(g.current_amount)} of ${f(g.target_amount)}${g.target_date ? `, by ${fmtDate(g.target_date)}` : ""}</p></div>`;
    }).join("")}</div></section>`;
}

const SLOTS = ["var(--s1)", "var(--s2)", "var(--s3)", "var(--s4)", "var(--s5)"];

function drawTrend() {
  const months = S.months;
  const tr = trend(S.tx, S.env, S.budgets, months, planSkip(S.settings));
  const labels = months.map((m) => monthLabel(m, "short"));
  const longLabels = months.map((m) => monthLabel(m));
  let series = [];
  const chips = $("#trend-chips");
  chips.innerHTML = "";

  if (S.trendMode === "plan") {
    series = [{ name: "Spent", color: "var(--line-main)", values: tr.total, width: 2.5 }];
    if (tr.plan.some((v) => v > 0)) series.push({ name: "Plan", color: "var(--muted)", values: tr.plan, dashed: true });
  } else if (S.trendMode === "groups") {
    series = SPEND_GROUPS.map((g, i) => ({ name: GROUP_NAMES[g], color: SLOTS[i], values: tr.groups[g] }));
  } else {
    const totals = {};
    for (const t of S.tx) if (S.env[t.envelope] && SPEND_GROUPS.includes(S.env[t.envelope].grp) && t.tx_type === "debit")
      totals[t.envelope] = (totals[t.envelope] || 0) + Number(t.amount);
    const ranked = Object.keys(totals).sort((a, b) => totals[b] - totals[a]);
    if (!S.trendPicks.length) S.trendPicks = ranked.slice(0, 3).map((slug, i) => ({ slug, slot: i }));
    S.trendPicks = S.trendPicks.filter((p) => totals[p.slug]);
    chips.innerHTML = `<div class="chips" role="group" aria-label="Categories to show, up to three">${ranked.map((slug) => {
      const p = S.trendPicks.find((x) => x.slug === slug);
      return `<button type="button" class="chip" data-pick="${slug}" aria-pressed="${!!p}">
        ${p ? `<span class="dot" style="background:${SLOTS[p.slot]}"></span>` : ""}${esc(S.env[slug].name)}</button>`;
    }).join("")}</div>`;
    $$("[data-pick]", chips).forEach((b) => b.addEventListener("click", () => {
      const slug = b.dataset.pick, i = S.trendPicks.findIndex((x) => x.slug === slug);
      if (i >= 0) S.trendPicks.splice(i, 1);
      else if (S.trendPicks.length >= 3) { toast("Show up to three categories at once. Remove one first."); return; }
      else {
        const used = S.trendPicks.map((x) => x.slot);
        S.trendPicks.push({ slug, slot: [0, 1, 2].find((s) => !used.includes(s)) });
      }
      drawTrend();
    }));
    series = S.trendPicks.map((p) => ({ name: S.env[p.slug].name, color: SLOTS[p.slot], values: tr.envelope(p.slug) }));
  }

  const host = $("#trend");
  if (!series.length) { host.innerHTML = `<p class="muted">Pick a category to draw its line.</p>`; $("#trend-tbl").innerHTML = ""; return; }
  const opts = { labels, longLabels, series, fmt: f, fmtAxis: fs, title: "Spending per month" };
  lineChart(host, opts);
  chartTable($("#trend-tbl"), opts);
}

// ── More (phones) ──────────────────────────────────────────────────────────
function more(main) {
  const pending = S.tx.filter(needsReview).length;
  main.innerHTML = `
    <div class="topbar"><h1>More</h1></div>
    <ul class="menu">
      <li><a href="#/review">${icon("check")}<span>Review<small>${pending ? `${pending} line${pending === 1 ? "" : "s"} to check` : "Nothing to check"}</small></span>${pending ? `<span class="count">${pending}</span>` : ""}</a></li>
      <li><a href="#/budgets">${icon("target")}<span>Budgets<small>Monthly targets per category</small></span></a></li>
      <li><a href="#/settings">${icon("gear")}<span>Settings<small>Pay, rent, statements, categories, rules, goals</small></span></a></li>
      <li><button type="button" id="m-theme">${icon("dots")}<span>Switch light or dark</span></button></li>
      <li><button type="button" id="m-out">${icon("dots")}<span>Sign out<small>${esc(S.profile?.email || "")}</small></span></button></li>
    </ul>`;
  $("#m-theme").addEventListener("click", toggleTheme);
  $("#m-out").addEventListener("click", () => sb.auth.signOut());
}

// ── Investments ────────────────────────────────────────────────────────────
function invest(main) {
  if (S.investError) {
    main.innerHTML = `<div class="topbar"><h1>Investments</h1></div><div class="empty"><h2>Investments are not set up yet</h2>
      <p>The database needs the investments update (migration 006). ${esc(S.investError)}</p></div>`;
    return;
  }
  const nw = netWorth();
  const a = { ...DEFAULT_ASSUMPTIONS, ...(S.settings.invest_assumptions || {}) };
  const now = nw.now, last = nw.series[nw.series.length - 1], prevNw = nw.series[nw.series.length - 2];
  const pattern = savingPattern(S.tx, S.env, S.months);
  if (S.assume.saving != null) pattern.saving = S.assume.saving;
  const blended = blendedReturn(now.rows, a);
  const horizon = S.horizon;
  const startM = last.month;
  const outflows = rentOutflows(S.settings, startM, horizon);
  const proj = project({ month: startM, cash: last.cash, invest: last.invest }, pattern, a, horizon, outflows, blended);
  const real = S.realMoney;
  const end = proj[proj.length - 1];
  const share = a.invest_share != null ? a.invest_share : pattern.investShare;
  const fxNow = fxAt(S.fx, today());
  const priceDay = S.quotes.map((q) => q.quote_date).sort().pop();
  const byKind = Object.keys(KINDS).map((k) => ({ k, v: now.rows.filter((r) => r.h.kind === k).reduce((s, r) => s + r.value, 0) })).filter((x) => x.v > 0);

  main.innerHTML = `
    <section class="band">${adire()}
      <div class="band-top"><h1>Investments</h1>
        <div class="band-actions">
          <button type="button" class="btn on-band ghost" id="inv-scan">Update from a screenshot</button>
          <button type="button" class="btn on-band" id="inv-add">${icon("plus")}Add holding</button>
        </div>
      </div>
      <div class="stats stats-4">
        <div class="stat stat-main"><p class="stat-label">Net worth today</p><p class="stat-num">${f(last.total)}</p>
          ${delta(last.total, prevNw?.total)}
          <p class="stat-sub">${fs(last.cash)} cash in your accounts and ${fs(now.value)} invested</p></div>
        <div class="stat"><p class="stat-label">Investments</p><p class="stat-num">${fs(now.value)}</p>
          <span class="delta ${now.gain >= 0 ? "good" : "bad"}">${icon(now.gain >= 0 ? "up" : "down", "di")}${fs(Math.abs(now.gain))}${now.gainPct != null ? `, ${(now.gainPct * 100).toFixed(1)}%` : ""} ${now.gain >= 0 ? "gain" : "loss"}</span></div>
        <div class="stat"><p class="stat-label">Money put in</p><p class="stat-num">${fs(now.invested)}</p><span class="delta flat">Across ${S.holdings.length} holding${S.holdings.length === 1 ? "" : "s"}</span></div>
        <div class="stat"><p class="stat-label">In ${monthLabel(end.month, "long")}</p><p class="stat-num">${fs(real ? end.baseReal : end.base)}</p>
          <span class="delta flat">Likely ${fs(real ? end.lowReal : end.low)} to ${fs(real ? end.highReal : end.high)}</span></div>
      </div>
      <div class="band-chart">
        <div class="panel-head"><h2>Net worth, then projected</h2>
          <div class="seg" role="group" aria-label="Projection length">
            ${[12, 36, 60].map((h) => `<button type="button" data-hz="${h}" aria-pressed="${horizon === h}">${h / 12} year${h > 12 ? "s" : ""}</button>`).join("")}
          </div></div>
        <div id="nw"></div>
        <p class="small chart-foot">
          <label class="switch"><input type="checkbox" id="real" ${real ? "checked" : ""}> In today's money</label>
          <button type="button" class="linkish" id="nw-table">${S.showNwTable ? "Hide the table" : "Show as a table"}</button></p>
        <div id="nw-tbl" ${S.showNwTable ? "" : "hidden"}></div>
      </div>
    </section>

    <section class="panel proj" aria-labelledby="proj-h">
      <div class="panel-head"><h2 id="proj-h">How the projection works</h2></div>
      <p>You keep about <b>${f(pattern.saving)}</b> a month after spending (the middle of your last ${pattern.months} months, so a bonus month does not skew it),
        and about <b>${Math.round(share * 100)}%</b> of that goes into savings and investments. Your investments are assumed to grow
        <b>${blended.toFixed(1)}%</b> a year, the mix of the rates below. ${outflows.length ? `Rent of ${f(S.settings.rent_amount)} comes out of savings ${outflows.length === 1 ? "once" : outflows.length + " times"}, in ${outflows.map((o) => monthLabel(o.month, "short") + " " + o.month.slice(0, 4)).join(", ")}.` : ""}
        The range assumes saving 20% less or more and returns 4 points lower or higher.
        ${real ? `Figures are shown in today's money, after ${a.inflation}% yearly inflation.` : `In naira of the day; tick "In today's money" to take out ${a.inflation}% yearly inflation.`}</p>
      <details class="assume"><summary>Change the assumptions</summary>
        <form id="assume" class="form-grid">
          <label class="field">Monthly saving<input type="number" step="any" name="saving" value="${Math.round(pattern.saving)}"><span class="hint">From your statements. Change it to test a plan.</span></label>
          <label class="field">Share invested, %<input type="number" step="any" min="0" max="100" name="invest_share" value="${Math.round(share * 100)}"></label>
          <label class="field">Savings and money market, % a year<input type="number" step="any" name="savings" value="${a.savings}"></label>
          <label class="field">T-bills and bonds, % a year<input type="number" step="any" name="fixed" value="${a.fixed}"><span class="hint">364-day T-bill: 17.75%, 9 Dec 2026</span></label>
          <label class="field">Nigerian shares, % a year<input type="number" step="any" name="ngx" value="${a.ngx}"></label>
          <label class="field">Dollar assets, % a year in dollars<input type="number" step="any" name="usd_return" value="${a.usd_return}"></label>
          <label class="field">Naira fall against the dollar, % a year<input type="number" step="any" name="naira_fall" value="${a.naira_fall}"></label>
          <label class="field">Inflation, % a year<input type="number" step="any" name="inflation" value="${a.inflation}"><span class="hint">14.06% in October 2026 (CBN)</span></label>
          <div class="form-actions"><button class="btn" type="submit">Save assumptions</button><button class="btn ghost" type="button" id="assume-reset">Use defaults</button></div>
        </form>
      </details>
    </section>

    <section class="section" aria-labelledby="hold-h">
      <div class="panel-head"><h2 id="hold-h">Holdings</h2>
        <span class="muted small">${priceDay ? `NGX prices ${fmtDate(priceDay)}` : "No live prices yet"}${fxNow ? `. $1 = ${f(fxNow)}` : ""}
          <button type="button" class="linkish" id="inv-prices">Refresh prices</button></span></div>
      ${byKind.length ? `<div class="alloc" role="img" aria-label="${byKind.map((x) => `${KINDS[x.k].name} ${Math.round((x.v / now.value) * 100)}%`).join(", ")}">
          ${byKind.map((x, i) => `<span style="flex:${x.v};background:${SLOTS[i]}"></span>`).join("")}</div>
        <ul class="legend alloc-key">${byKind.map((x, i) => `<li><i class="sw" style="background:${SLOTS[i]}"></i>${KINDS[x.k].name} ${Math.round((x.v / now.value) * 100)}%</li>`).join("")}</ul>` : ""}
      ${S.holdings.length ? `<div class="table-wrap"><table class="stack holdings">
        <thead><tr><th>Holding</th><th class="num">Value</th><th class="num">Put in</th><th class="num">Gain or loss</th><th>Updated</th><th><span class="sr-only">Actions</span></th></tr></thead>
        <tbody>${now.rows.sort((x, y) => y.value - x.value).map((r) => {
          const h = r.h, sc = nw.entries.filter((e) => e.holding_id === h.id && e.source === "statement").length;
          return `<tr>
            <td data-l="Holding"><b>${esc(h.name)}</b><span class="sub">${KINDS[h.kind].name}${h.symbol ? `, ${esc(h.symbol)}` : ""}${h.kind === "usd" ? `, $${Math.round(r.native).toLocaleString("en-NG")}` : ""}${h.rate_pct ? `, ${h.rate_pct}% a year` : ""}${sc ? `, ${sc} payment${sc === 1 ? "" : "s"} from statements` : ""}</span></td>
            <td class="num" data-l="Value">${f(r.value)}</td>
            <td class="num" data-l="Put in">${f(r.invested)}</td>
            <td class="num" data-l="Gain or loss"><span class="${r.gain >= 0 ? "under" : "over"}">${icon(r.gain >= 0 ? "up" : "down", "di")}${f(Math.abs(r.gain))}${r.gainPct != null ? ` (${(r.gainPct * 100).toFixed(1)}%)` : ""}</span></td>
            <td data-l="Updated" class="small">${h.kind === "ngx" ? (r.priceDate ? `Live price ${fmtDate(r.priceDate)}` : "At cost, no price yet") : r.estimated ? `Estimated from ${fmtDate(lastValueDate(h, nw.entries) || h.start_date)}` : `Stated ${fmtDate(lastValueDate(h, nw.entries))}`}</td>
            <td><button class="btn ghost small" data-upd="${h.id}">Update</button></td></tr>`;
        }).join("")}</tbody></table></div>`
      : `<div class="empty"><h2>Add your first holding</h2><p>Savings plans, Nigerian shares, dollar assets, T-bills and deposits. Add what you hold and VenaNow tracks the gain and your net worth.</p>
          <button class="btn" id="inv-add2">${icon("plus")}Add holding</button></div>`}
    </section>`;

  $$("[data-hz]").forEach((b) => b.addEventListener("click", () => { S.horizon = Number(b.dataset.hz); render(); }));
  $("#real").addEventListener("change", (e) => { S.realMoney = e.target.checked; render(); });
  $("#nw-table").addEventListener("click", () => { S.showNwTable = !S.showNwTable; render(); });
  $("#inv-add").addEventListener("click", () => openHolding());
  $("#inv-add2")?.addEventListener("click", () => openHolding());
  $("#inv-scan").addEventListener("click", () => openScan());
  $("#inv-prices").addEventListener("click", refreshPrices);
  $$("[data-upd]").forEach((b) => b.addEventListener("click", () => openUpdate(b.dataset.upd)));
  $("#assume").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const fd = new FormData(ev.target), num = (k) => Number(fd.get(k));
    const next = { savings: num("savings"), fixed: num("fixed"), ngx: num("ngx"), usd_return: num("usd_return"), naira_fall: num("naira_fall"),
      inflation: num("inflation"), invest_share: Math.min(100, Math.max(0, num("invest_share"))) / 100 };
    if (Object.values(next).some((v) => !Number.isFinite(v))) { toast("Check the numbers in the assumptions."); return; }
    S.assume.saving = num("saving") === Math.round(savingPattern(S.tx, S.env, S.months).saving) ? null : num("saving");
    await saveSettings({ invest_assumptions: next });
    toast("Assumptions saved. The projection uses them now."); render();
  });
  $("#assume-reset").addEventListener("click", async () => { S.assume.saving = null; await saveSettings({ invest_assumptions: null }); toast("Back to the default assumptions."); render(); });

  // chart: history solid, projection dashed with its range
  const hist = nw.series, H = hist.length, all = hist.map((r) => r.month).concat(proj.map((r) => r.month));
  const pick = (r, k) => (real ? r[k + "Real"] : r[k]);
  const pad = (arr, before, after) => Array(before).fill(null).concat(arr, Array(after).fill(null));
  const opts = {
    labels: all.map((m) => monthLabel(m, "short") + (m.endsWith("-01") || all.length <= 14 ? "" : "")).map((l, i) => (all[i].endsWith("-01") ? `${l} ${all[i].slice(2, 4)}` : l)),
    longLabels: all.map((m) => monthLabel(m)),
    series: [
      { name: "Net worth", color: "var(--line-main)", values: pad(hist.map((r) => r.total), 0, proj.length), width: 2.5 },
      { name: "Invested", color: "var(--s1)", values: pad(hist.map((r) => r.invest), 0, proj.length) },
      { name: "Projected", color: "var(--line-main)", dashed: true, values: pad([hist[H - 1].total].concat(proj.map((r) => pick(r, "base"))), H - 1, 0) },
    ],
    band: { lo: pad([hist[H - 1].total].concat(proj.map((r) => pick(r, "low"))), H - 1, 0), hi: pad([hist[H - 1].total].concat(proj.map((r) => pick(r, "high"))), H - 1, 0), color: "var(--line-main)", name: "Likely range" },
    split: H - 1, splitLabel: "Today", fmt: f, fmtAxis: fs, title: "Net worth by month, with a projection",
  };
  lineChart($("#nw"), opts);
  chartTable($("#nw-tbl"), opts);
}

const lastValueDate = (h, entries) => entries.filter((e) => e.holding_id === h.id && e.kind === "value").map((e) => e.entry_date).sort().pop();

async function saveSettings(patch) {
  const { error } = await sb.from("user_settings").upsert({ user_id: S.profile.id, ...patch }, { onConflict: "user_id" });
  if (error) { toast(errText(error)); return; }
  await loadSettings();
}

async function refreshPrices() {
  toast("Getting the latest prices");
  try {
    const { data, error } = await sb.functions.invoke("venanow", { body: { action: "market" } });
    if (error) throw new Error((await error.context?.json?.().catch(() => null))?.error || error.message);
    await loadInvest();
    toast(data.note || `Prices updated: ${data.quotes || 0} share price${data.quotes === 1 ? "" : "s"}${data.fx ? " and the dollar rate" : ""}.`);
    render();
  } catch (e) { toast(errText(e)); }
}

// A screenshot, shrunk to 2000px and sent as JPEG text
async function jpegBase64(file) {
  const bmp = await createImageBitmap(file, { imageOrientation: "from-image" });
  const k = Math.min(1, 2000 / Math.max(bmp.width, bmp.height));
  const c = document.createElement("canvas");
  c.width = Math.round(bmp.width * k); c.height = Math.round(bmp.height * k);
  c.getContext("2d").drawImage(bmp, 0, 0, c.width, c.height);
  return c.toDataURL("image/jpeg", 0.88).split(",")[1];
}

// Add a holding: the fields follow the kind
function openHolding() {
  const t = today();
  dlg.innerHTML = `<form id="hold" class="dlg-form"><div class="dlg-body">
    <h2 id="dlg-title">Add a holding</h2>
    <fieldset class="kinds"><legend>What is it?</legend>
      ${Object.entries(KINDS).map(([k, v], i) => `<label class="kind"><input type="radio" name="kind" value="${k}" ${i === 0 ? "checked" : ""}><span>${v.name}</span></label>`).join("")}
    </fieldset>
    <div class="form-grid" id="hold-fields"></div>
    <p class="err" id="hold-err" role="alert"></p></div>
    <div class="dlg-foot"><button type="button" class="btn ghost" data-close>Cancel</button><button class="btn" type="submit">Add holding</button></div></form>`;
  const fields = {
    savings: `<label class="field">Name<input name="name" required placeholder="Cowrywise Halal fund"></label>
      <label class="field">Balance now<input name="value" type="number" step="any" min="0" required></label>
      <label class="field">Money put in so far<input name="invested" type="number" step="any" min="0"><span class="hint">Leave empty if the statements cover it.</span></label>
      <label class="field">Yearly rate, %<input name="rate_pct" type="number" step="any" value="${DEFAULT_ASSUMPTIONS.savings}"></label>
      <label class="field">Find payments in statements<input name="match_text" placeholder="COWRYWISE"><span class="hint">Text in your bank narration for money sent here.</span></label>`,
    ngx: `<label class="field">Ticker<input name="symbol" required placeholder="GTCO" autocapitalize="characters"></label>
      <label class="field">Units<input name="units" type="number" step="any" min="0" required></label>
      <label class="field">Total cost<input name="invested" type="number" step="any" min="0" required></label>
      <label class="field">Bought on<input name="start_date" type="date" value="${t}"></label>
      <label class="field">Name<input name="name" placeholder="Optional, e.g. GTCO shares"></label>`,
    usd: `<label class="field">Name<input name="name" required placeholder="Risevest US stocks"></label>
      <label class="field">Value now, in dollars<input name="value" type="number" step="any" min="0" required></label>
      <label class="field">Money put in, in naira<input name="invested" type="number" step="any" min="0"><span class="hint">What left your bank. Leave empty if the statements cover it.</span></label>
      <label class="field">Find payments in statements<input name="match_text" placeholder="RISEVEST"></label>`,
    fixed: `<label class="field">Name<input name="name" required placeholder="364-day T-bill"></label>
      <label class="field">Amount put in<input name="invested" type="number" step="any" min="0" required></label>
      <label class="field">Yearly rate, %<input name="rate_pct" type="number" step="any" required value="${DEFAULT_ASSUMPTIONS.fixed}"></label>
      <label class="field">Start date<input name="start_date" type="date" required value="${t}"></label>
      <label class="field">Maturity date<input name="maturity_date" type="date"></label>`,
  };
  const form = $("#hold", dlg);
  const draw = () => { $("#hold-fields").innerHTML = fields[form.kind.value]; };
  draw();
  form.addEventListener("change", (e) => { if (e.target.name === "kind") draw(); });
  $("[data-close]", dlg).addEventListener("click", () => dlg.close());
  form.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const fd = new FormData(form), kind = fd.get("kind"), num = (k) => (fd.get(k) === null || fd.get(k) === "" ? null : Number(fd.get(k)));
    const err = $("#hold-err");
    const symbol = String(fd.get("symbol") || "").trim().toUpperCase() || null;
    const name = String(fd.get("name") || "").trim() || (symbol ? `${symbol} shares` : "");
    if (!name) { err.textContent = "Give the holding a name."; return; }
    const start = fd.get("start_date") || t;
    const h = { user_id: S.profile.id, name, kind, currency: KINDS[kind].currency, symbol, rate_pct: num("rate_pct"),
      start_date: start, maturity_date: fd.get("maturity_date") || null, match_text: String(fd.get("match_text") || "").trim() || null };
    const { data, error } = await sb.from("holdings").insert(h).select();
    if (error) { err.textContent = errText(error); return; }
    const id = data[0].id, es = [];
    if (num("invested")) es.push({ kind: "contribution", amount: num("invested"), currency: "NGN", units: num("units"), entry_date: start });
    if (num("value") != null) es.push({ kind: "value", amount: num("value"), currency: KINDS[kind].currency, entry_date: t });
    if (es.length) {
      const { error: e2 } = await sb.from("holding_entries").insert(es.map((e) => ({ user_id: S.profile.id, holding_id: id, source: "manual", ...e })));
      if (e2) { err.textContent = errText(e2); return; }
    }
    await loadInvest(); dlg.close(); toast(`Added ${name}.`); render();
  });
  dlg.showModal();
}

// Update one holding: a new value, money in or out, or remove it
function openUpdate(id) {
  const h = S.holdings.find((x) => x.id === id); if (!h) return;
  const r = holdingAt(h, allEntries(), today(), market());
  const hist = allEntries().filter((e) => e.holding_id === id).sort((a, b) => (a.entry_date < b.entry_date ? 1 : -1)).slice(0, 8);
  const unit = h.kind === "usd" ? "in dollars" : "";
  dlg.innerHTML = `<form id="upd" class="dlg-form"><div class="dlg-body">
    <h2 id="dlg-title">${esc(h.name)}</h2>
    <p class="dlg-tx">Worth <b>${f(r?.value || 0)}</b> today against <b>${f(r?.invested || 0)}</b> put in.</p>
    <fieldset class="kinds"><legend>What happened?</legend>
      ${h.kind !== "ngx" ? `<label class="kind"><input type="radio" name="what" value="value" checked><span>New value</span></label>` : ""}
      <label class="kind"><input type="radio" name="what" value="contribution" ${h.kind === "ngx" ? "checked" : ""}><span>${h.kind === "ngx" ? "Bought more" : "Put money in"}</span></label>
      <label class="kind"><input type="radio" name="what" value="withdrawal"><span>${h.kind === "ngx" ? "Sold" : "Took money out"}</span></label>
    </fieldset>
    <div class="form-grid">
      <label class="field">Amount ${h.kind === "usd" ? "(dollars for a value, naira for money in or out)" : ""}<input name="amount" type="number" step="any" min="0" required></label>
      ${h.kind === "ngx" ? `<label class="field">Units<input name="units" type="number" step="any" min="0" required></label>` : ""}
      <label class="field">Date<input name="date" type="date" value="${today()}" required></label>
    </div>
    ${hist.length ? `<details><summary>History</summary><ul class="list small">${hist.map((e) => `<li><span>${fmtDate(e.entry_date)}: ${e.kind === "value" ? "value" : e.kind === "contribution" ? "money in" : "money out"} ${e.currency === "USD" ? "$" + Number(e.amount).toLocaleString("en-NG") : f(e.amount)}${e.units ? `, ${e.units} units` : ""}</span><span class="muted">${e.source === "statement" ? "from statement" : e.source === "screenshot" ? "from screenshot" : ""}</span></li>`).join("")}</ul></details>` : ""}
    <p class="err" id="upd-err" role="alert"></p></div>
    <div class="dlg-foot"><button type="button" class="btn danger" id="upd-del">Remove holding</button><span style="flex:1"></span>
      <button type="button" class="btn ghost" data-close>Cancel</button><button class="btn" type="submit">Save</button></div></form>`;
  const form = $("#upd", dlg);
  $("[data-close]", dlg).addEventListener("click", () => dlg.close());
  $("#upd-del").addEventListener("click", async (e) => {
    if (e.target.dataset.sure !== "1") { e.target.dataset.sure = "1"; e.target.textContent = "Remove, are you sure?"; return; }
    const { error } = await sb.from("holdings").delete().eq("id", id);
    if (error) { toast(errText(error)); return; }
    await loadInvest(); dlg.close(); toast(`Removed ${h.name}.`); render();
  });
  form.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const fd = new FormData(form), what = fd.get("what"), amount = Number(fd.get("amount"));
    if (!(amount >= 0)) { $("#upd-err").textContent = "Enter an amount."; return; }
    const row = { user_id: S.profile.id, holding_id: id, kind: what, amount, entry_date: fd.get("date"), source: "manual",
      currency: what === "value" ? KINDS[h.kind].currency : "NGN", units: fd.get("units") ? Number(fd.get("units")) : null };
    const { error } = await sb.from("holding_entries").insert(row);
    if (error) { $("#upd-err").textContent = errText(error); return; }
    await loadInvest(); dlg.close(); toast(`Updated ${h.name}.`); render();
  });
  dlg.showModal();
}

// Read balances from a screenshot of an investment app
function openScan() {
  dlg.innerHTML = `<div class="dlg-body">
    <h2 id="dlg-title">Update from a screenshot</h2>
    <p>Take a screenshot of your portfolio in Cowrywise, Risevest, Bamboo, PiggyVest or your broker. VenaNow reads each balance and matches it to your holdings. You check the numbers before anything is saved.</p>
    <label class="btn" style="align-self:flex-start">Choose a screenshot<input type="file" id="scan-file" class="sr-only" accept="image/*"></label>
    <div id="scan-out"></div></div>
    <div class="dlg-foot"><button type="button" class="btn ghost" data-close>Close</button></div>`;
  $("[data-close]", dlg).addEventListener("click", () => dlg.close());
  $("#scan-file").addEventListener("change", async (e) => {
    const file = e.target.files[0]; if (!file) return;
    const out = $("#scan-out");
    out.innerHTML = `<p role="status">Reading ${esc(file.name)}</p><div class="progress"><i></i></div>`;
    try {
      const { data: body, error } = await sb.functions.invoke("venanow", { body: { action: "scan", image: await jpegBase64(file) } });
      if (error) throw new Error((await error.context?.json?.().catch(() => null))?.error || "Could not read the screenshot.");
      const items = body.items || [];
      if (!items.length) { out.innerHTML = `<p class="err">No balances found. Try a screenshot that shows each holding's value.</p>`; return; }
      out.innerHTML = `<form id="scan-form"><p class="small muted">${esc(body.note || "Check each value, pick the holding it belongs to, then save.")}</p>
        <ul class="list">${items.map((it, i) => `<li style="flex-wrap:wrap;gap:8px">
          <span style="flex:1 1 160px"><b>${esc(it.label)}</b><span class="sub">${it.currency === "USD" ? "Dollars" : "Naira"}</span></span>
          <input type="number" step="any" name="v${i}" value="${Number(it.value)}" aria-label="Value for ${esc(it.label)}" style="max-width:150px">
          <select name="h${i}" aria-label="Holding for ${esc(it.label)}"><option value="">Skip</option>${S.holdings.filter((h) => h.kind !== "ngx").map((h) =>
            `<option value="${h.id}" ${it.holding_id === h.id ? "selected" : ""}>${esc(h.name)}</option>`).join("")}</select></li>`).join("")}</ul>
        <div class="form-actions"><button class="btn" type="submit">Save values</button></div></form>`;
      $("#scan-form").addEventListener("submit", async (ev) => {
        ev.preventDefault();
        const fd2 = new FormData(ev.target), rows = [];
        items.forEach((it, i) => {
          const hid = fd2.get("h" + i); if (!hid) return;
          const h = S.holdings.find((x) => x.id === hid);
          rows.push({ user_id: S.profile.id, holding_id: hid, kind: "value", amount: Number(fd2.get("v" + i)), currency: KINDS[h.kind].currency, entry_date: today(), source: "screenshot" });
        });
        if (!rows.length) { toast("Pick at least one holding."); return; }
        const { error } = await sb.from("holding_entries").insert(rows);
        if (error) { toast(errText(error)); return; }
        await loadInvest(); dlg.close(); toast(`Saved ${rows.length} value${rows.length === 1 ? "" : "s"} from the screenshot.`); render();
      });
    } catch (err) { out.innerHTML = `<p class="err">${esc(errText(err))}</p>`; }
  });
  dlg.showModal();
}

// ── Review queue ───────────────────────────────────────────────────────────
function review(main) {
  const q = S.tx.filter(needsReview).sort((a, b) => Number(hasSuggestion(b)) - Number(hasSuggestion(a)) || b.amount - a.amount);
  const name = (slug) => esc(S.env[slug]?.name || "None");
  main.innerHTML = `
    <div class="topbar"><h1>Review</h1></div>
    <p class="subline" style="margin:-12px 0 20px">These lines could belong in more than one category. Keep the suggestion or change it. Every answer teaches VenaNow: after two matching answers for the same payee or shop, it files the next ones for you.</p>
    ${q.length ? `<ul class="queue">${q.map((t) => {
      const sug = hasSuggestion(t);
      return `
      <li class="q-item" data-id="${t.id}">
        <div>
          <p class="desc">${esc(t.description || t.raw_description)}</p>
          <p class="meta">${fmtDate(t.tx_date)}, <span class="num">${f(t.amount)}</span> ${t.tx_type === "debit" ? "out" : "in"}</p>
          ${sug
            ? `<p class="guess">Your past answers suggest <strong>${name(t.learned_envelope)}</strong>, <span class="why">like ${esc(t.learned_reason || "")}</span>. Now in ${name(t.envelope)}.</p>`
            : `<p class="guess">Suggested: <strong>${name(t.envelope)}</strong>${t.envelope_source === "learned" && t.learned_reason ? ` <span class="why">(learned from ${esc(t.learned_reason)})</span>` : ""}</p>`}
        </div>
        <div class="q-actions">
          ${sug ? `<button class="btn small" data-use="${t.id}">Use ${name(t.learned_envelope)}</button>` : ""}
          <button class="btn ghost small" data-keep="${t.id}">Keep ${name(t.envelope)}</button>
          <button class="btn ${sug ? "ghost " : ""}small" data-change="${t.id}">Change category</button>
        </div>
      </li>`; }).join("")}</ul>`
    : `<div class="empty"><h2>Nothing to review</h2><p>Every line has a category you have confirmed or VenaNow is sure about. You can still change any line from Transactions.</p>
       <a class="btn ghost" href="#/transactions">Go to transactions</a></div>`}`;
  $$("[data-keep]").forEach((b) => b.addEventListener("click", async () => {
    b.disabled = true;
    const t = S.tx.find((x) => x.id === b.dataset.keep);
    const before = snapshot();
    const { error } = await sb.rpc("confirm_category", { p_tx: t.id });
    if (error) { toast(errText(error)); b.disabled = false; return; }
    await loadTx();
    toast(`Kept ${S.env[t.envelope]?.name}.${taught(before, [t.id])}`);
    render();
  }));
  $$("[data-use]").forEach((b) => b.addEventListener("click", async () => {
    b.disabled = true;
    const t = S.tx.find((x) => x.id === b.dataset.use), env = t.learned_envelope, before = snapshot();
    const { error } = await sb.rpc("recategorize", { p_tx: t.id, p_envelope: env, p_scope: "one", p_match: null });
    if (error) { toast(errText(error)); b.disabled = false; return; }
    await loadTx();
    toast(`Moved to ${S.env[env]?.name}.${taught(before, [t.id])}`);
    render();
  }));
  $$("[data-change]").forEach((b) => b.addEventListener("click", () => openRecat(b.dataset.change)));
}

/** Category, source and review state of every line, to spot what the learner changed. */
function snapshot() { return new Map(S.tx.map((t) => [t.id, [t.envelope, t.envelope_source, needsReview(t)]])); }
function taught(before, skip) {
  const { moved, cleared } = learnedChanges(before, S.tx, skip);
  const lines = (n) => `${n} similar line${n === 1 ? "" : "s"}`;
  if (moved && cleared) return ` VenaNow learned from this: moved ${lines(moved)} and ${cleared} more no longer need checking.`;
  if (moved) return ` VenaNow learned from this and moved ${lines(moved)}.`;
  if (cleared) return ` VenaNow learned from this: ${lines(cleared)} no longer need checking.`;
  return "";
}

// ── Recategorise dialog ────────────────────────────────────────────────────
function openRecat(id) {
  const t = S.tx.find((x) => x.id === id);
  if (!t) return;
  const guess = guessMatch(t);
  dlg.innerHTML = `
    <form method="dialog" id="recat">
      <div class="dlg-body">
        <h2 id="dlg-title">Change category</h2>
        <div class="dlg-tx"><p class="desc">${esc(t.raw_description || t.description)}</p>
          <p class="meta">${fmtDate(t.tx_date)}, ${f(t.amount)} ${t.tx_type === "debit" ? "out" : "in"}. Now in ${esc(S.env[t.envelope]?.name || "no category")}.</p></div>
        <label class="field">New category
          <select name="env" id="rc-env">${envOptions(t.envelope)}<option value="__new">Add a new category</option></select>
        </label>
        <div id="rc-new" class="form-grid hidden">
          <label class="field">Name<input type="text" name="newname" maxlength="60" placeholder="For example, Church projects"></label>
          <label class="field">Group<select name="newgrp"><option value="needs">Needs</option><option value="wants" selected>Wants</option><option value="debt">Debt</option><option value="savings">Savings</option></select></label>
        </div>
        <fieldset>
          <legend>Apply to</legend>
          <label class="choice"><input type="radio" name="scope" value="one" checked>
            <div><b>Just this one</b><span>Only this line changes. Future statements are not affected.</span></div></label>
          <label class="choice"><input type="radio" name="scope" value="similar">
            <div><b>All similar lines, now and in future</b><span>Saves a rule. Matching lines you already have change too, except ones you set by hand.</span>
              <div class="match-box hidden" id="rc-matchbox">
                <label class="field">Match lines whose description contains
                  <input type="text" name="match" id="rc-match" value="${esc(guess)}" minlength="3"></label>
                <span class="small muted" id="rc-count" aria-live="polite"></span>
              </div></div></label>
        </fieldset>
        <p class="err" id="rc-err" role="alert"></p>
      </div>
      <div class="dlg-foot">
        <button type="button" class="btn ghost" id="rc-cancel">Cancel</button>
        <button type="submit" class="btn" id="rc-save">Change category</button>
      </div>
    </form>`;
  const form = $("#recat", dlg);
  const updateCount = () => {
    const n = similarLines(S.tx, t, $("#rc-match").value).length;
    $("#rc-count").textContent = $("#rc-match").value.trim().length < 3 ? "Type at least 3 characters."
      : `${n} line${n === 1 ? "" : "s"} you have now will change, plus any in future statements.`;
  };
  form.addEventListener("change", (e) => {
    if (e.target.name === "scope") { $("#rc-matchbox").classList.toggle("hidden", e.target.value !== "similar"); updateCount(); }
    if (e.target.name === "env") $("#rc-new").classList.toggle("hidden", e.target.value !== "__new");
  });
  $("#rc-match").addEventListener("input", updateCount);
  $("#rc-cancel").addEventListener("click", () => dlg.close());
  form.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const fd = new FormData(form), err = $("#rc-err"), btn = $("#rc-save");
    let envSlug = fd.get("env");
    const scope = fd.get("scope"), match = String(fd.get("match") || "").trim();
    err.textContent = "";
    if (scope === "similar" && match.length < 3) { err.textContent = "Give at least 3 characters to match similar lines."; return; }
    btn.disabled = true;
    try {
      if (envSlug === "__new") {
        const name = String(fd.get("newname") || "").trim();
        if (!name) throw new Error("Name the new category.");
        const { data, error } = await sb.rpc("create_category", { p_name: name, p_group: fd.get("newgrp"), p_kind: fd.get("newgrp") === "savings" ? "save" : "spend" });
        if (error) throw error;
        envSlug = data;
        await loadEnvelopes();
      }
      if (envSlug === t.envelope && scope === "one") {
        const before = snapshot();
        const { error } = await sb.rpc("confirm_category", { p_tx: t.id });
        if (error) throw error;
        await loadTx();
        dlg.close(); toast(`Kept ${S.env[envSlug].name}.${taught(before, [t.id])}`); render(); return;
      }
      const before = snapshot();
      const { data, error } = await sb.rpc("recategorize", { p_tx: t.id, p_envelope: envSlug, p_scope: scope, p_match: scope === "similar" ? match : null });
      if (error) throw error;
      await Promise.all([loadTx(), scope === "similar" ? loadRules() : null]);
      // lines the rule itself changed are not the learner's doing
      const ruled = scope === "similar" ? S.tx.filter((x) => x.envelope_source === "user" && before.get(x.id)?.[1] !== "user").map((x) => x.id) : [];
      dlg.close();
      const n = data?.lines_changed ?? 1;
      toast((scope === "similar"
        ? `Moved ${n} line${n === 1 ? "" : "s"} to ${S.env[envSlug].name}. Future statements will follow this rule.`
        : `Moved to ${S.env[envSlug].name}.`) + taught(before, [t.id, ...ruled]));
      render();
    } catch (e) { err.textContent = errText(e); btn.disabled = false; }
  });
  dlg.showModal();
  $("#rc-env").focus();
}

// ── Transactions ───────────────────────────────────────────────────────────
function transactions(main, r) {
  const p = r.params;
  const F = {
    month: p.get("month") ?? "", grp: p.get("grp") ?? "", env: p.get("env") ?? "", dir: p.get("dir") ?? "",
    acct: p.get("acct") ?? "", q: p.get("q") ?? "", review: p.get("review") === "1",
  };
  const ql = F.q.toLowerCase();
  const rows = S.tx.filter((t) => (!F.month || monthOf(t.tx_date) === F.month)
    && (!F.grp || S.env[t.envelope]?.grp === F.grp) && (!F.env || t.envelope === F.env)
    && (!F.dir || t.tx_type === F.dir) && (!F.acct || t.account_id === F.acct)
    && (!F.review || needsReview(t))
    && (!ql || String(t.raw_description || t.description).toLowerCase().includes(ql)));
  const out = rows.filter((t) => t.tx_type === "debit").reduce((s, t) => s + Number(t.amount), 0);
  const inn = rows.filter((t) => t.tx_type === "credit").reduce((s, t) => s + Number(t.amount), 0);
  const shown = rows.slice(0, S.txLimit);
  const srcName = { manual: "set by you", user: "your rule", holder: "own account", learned: "learned", rule: "", amount: "", category: "" };

  main.innerHTML = `
    <div class="topbar"><h1>Transactions</h1></div>
    <form class="filters" id="tx-filters" role="search">
      <label class="field grow">Search<input type="search" name="q" value="${esc(F.q)}" placeholder="Name, shop or reference"></label>
      <label class="field">Month<select name="month"><option value="">All months</option>${[...S.months].reverse().map((m) => `<option value="${m}" ${m === F.month ? "selected" : ""}>${monthLabel(m)}</option>`).join("")}</select></label>
      <label class="field">Group<select name="grp"><option value="">All groups</option>${Object.entries(GROUP_NAMES).map(([g, n]) => `<option value="${g}" ${g === F.grp ? "selected" : ""}>${n}</option>`).join("")}</select></label>
      <label class="field">Category<select name="env"><option value="">All categories</option>${envOptions(F.env)}</select></label>
      <label class="field">Direction<select name="dir"><option value="">In and out</option><option value="debit" ${F.dir === "debit" ? "selected" : ""}>Money out</option><option value="credit" ${F.dir === "credit" ? "selected" : ""}>Money in</option></select></label>
      ${S.accounts.length > 1 ? `<label class="field">Account<select name="acct"><option value="">All accounts</option>${S.accounts.map((a) => `<option value="${a.id}" ${a.id === F.acct ? "selected" : ""}>${esc(a.bank_name)} ${esc((a.account_number || "").slice(-4))}</option>`).join("")}</select></label>` : ""}
      <label class="field" style="flex:0 0 auto;flex-direction:row;align-items:center;gap:8px;min-height:40px"><input type="checkbox" name="review" value="1" ${F.review ? "checked" : ""}> Needs review only</label>
    </form>
    <p class="summary-line">${rows.length} line${rows.length === 1 ? "" : "s"}. Out <strong class="num">${f(out)}</strong>, in <strong class="num">${f(inn)}</strong>.
      ${Object.values(F).some(Boolean) ? `<a href="#/transactions">Clear filters</a>` : ""}</p>
    ${rows.length ? `<div class="table-wrap"><table>
      <thead><tr><th>Date</th><th>Description</th><th>Category</th><th class="num">Out</th><th class="num">In</th><th class="num">Balance</th></tr></thead>
      <tbody>${shown.map((t) => `<tr>
        <td class="num" style="text-align:left">${fmtDate(t.tx_date)}</td>
        <td><span class="desc">${esc(t.description || t.raw_description)}</span>${t.description && t.raw_description && t.raw_description !== t.description ? `<span class="sub">${esc(t.raw_description.slice(0, 90))}</span>` : ""}</td>
        <td><button class="cat-btn" data-change="${t.id}" aria-label="Change category, now ${esc(S.env[t.envelope]?.name || "none")}">
          ${needsReview(t) ? `<span aria-hidden="true" style="color:var(--warn)">●</span>` : ""}${esc(S.env[t.envelope]?.name || "None")}
          ${srcName[t.envelope_source] ? `<span class="src"${t.envelope_source === "learned" && t.learned_reason ? ` title="Learned from ${esc(t.learned_reason)}"` : ""}>${srcName[t.envelope_source]}</span>` : ""}</button></td>
        <td class="num money-out">${t.tx_type === "debit" ? f(t.amount) : ""}</td>
        <td class="num money-in">${t.tx_type === "credit" ? f(t.amount) : ""}</td>
        <td class="num muted">${t.balance != null ? f(t.balance) : ""}</td>
      </tr>`).join("")}</tbody></table></div>
      ${rows.length > shown.length ? `<p style="margin-top:14px"><button class="btn ghost" id="more">Show ${Math.min(100, rows.length - shown.length)} more</button></p>` : ""}`
    : `<div class="empty"><h2>No lines match</h2><p>Change or clear the filters.</p></div>`}`;

  const form = $("#tx-filters");
  const apply = () => {
    const fd = new FormData(form), qs = new URLSearchParams();
    for (const [k, v] of fd.entries()) if (v) qs.set(k, v);
    S.txLimit = 100;
    location.hash = "#/transactions" + (qs.toString() ? "?" + qs : "");
  };
  form.addEventListener("change", apply);
  form.addEventListener("submit", (e) => { e.preventDefault(); apply(); });
  let typing;
  form.q.addEventListener("input", () => { clearTimeout(typing); typing = setTimeout(apply, 400); });
  if (F.q && document.activeElement === document.body) { form.q.focus(); form.q.setSelectionRange(F.q.length, F.q.length); }
  $("#more")?.addEventListener("click", () => { S.txLimit += 100; render(); });
  $$("[data-change]").forEach((b) => b.addEventListener("click", () => openRecat(b.dataset.change)));
}

// ── Budgets ────────────────────────────────────────────────────────────────
function budgets(main) {
  const month = S.month || new Date().toISOString().slice(0, 7);
  const skip = planSkip(S.settings);
  const m = S.months.length ? monthTotals(S.tx, S.env, S.budgets, month, skip) : { byEnv: {}, spent: 0, plan: 0 };
  const prev = S.months.filter((x) => x < month).slice(-3);
  const avg = (slug) => prev.length ? prev.reduce((s, p) => s + (monthTotals(S.tx, S.env, S.budgets, p).byEnv[slug] || 0), 0) / prev.length : 0;
  const groups = ["needs", "wants", "debt", "savings"];

  main.innerHTML = `
    <div class="topbar"><h1>Budgets</h1>${monthSelect()}</div>
    <p class="subline" style="margin:-12px 0 20px">Set a monthly target for each category. A change applies from ${monthLabel(month)} onwards; earlier months keep the target they had.</p>
    <form id="bud">
    ${groups.map((g) => {
      const items = S.envList.filter((e) => e.grp === g);
      return `<section class="section"><h2>${GROUP_NAMES[g]}</h2>
        <div class="table-wrap" style="margin-top:10px"><table>
          <thead><tr><th>Category</th><th class="num">Monthly target</th><th class="num">${monthLabel(month, "short")} actual</th><th class="num">${prev.length ? `Average, last ${prev.length}` : "Average"}</th><th>Status</th></tr></thead>
          <tbody>${items.map((e) => {
            const t = budgetFor(S.budgets, e.slug, month), a = m.byEnv[e.slug] || 0, av = avg(e.slug);
            const rent = e.slug === "rent";
            const status = !t ? (a ? `<span class="muted">No target</span>` : "") : a > t ? `<span class="over">▲ ${f(a - t)} over</span>` : `<span class="under">${f(t - a)} left</span>`;
            return `<tr><td>${esc(e.name)}${rent ? `<span class="sub">From your rent settings${skip.includes("rent") ? ", paid from savings" : ""}</span>` : ""}</td>
              <td class="num">${rent ? f(t) : `<input type="number" inputmode="numeric" min="0" step="any" name="b_${e.slug}" value="${t || ""}" placeholder="0" style="max-width:150px;text-align:right" aria-label="Monthly target for ${esc(e.name)}">`}</td>
              <td class="num">${a ? f(a) : ""}</td><td class="num muted">${av ? f(av) : ""}</td><td>${rent && skip.includes("rent") ? "" : status}</td></tr>`;
          }).join("")}</tbody></table></div></section>`;
    }).join("")}
    <div class="form-actions"><button class="btn" type="submit">Save targets</button>
      <a class="btn ghost" href="#/settings#categories">Add a category</a><span class="muted small" id="bud-msg" role="status"></span></div>
    </form>`;
  bindMonth();
  $("#bud").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const fd = new FormData(ev.target), btn = ev.target.querySelector("button[type=submit]");
    const changes = [];
    for (const [k, v] of fd.entries()) {
      const slug = k.slice(2), val = v === "" ? 0 : Number(v);
      if (!Number.isFinite(val) || val < 0) { toast(`Check the target for ${S.env[slug].name}.`); return; }
      if (val !== budgetFor(S.budgets, slug, month))
        changes.push({ user_id: S.profile.id, envelope: slug, monthly_amount: val, effective_from: month + "-01", note: "Set in the app" });
    }
    if (!changes.length) { toast("No targets changed."); return; }
    btn.disabled = true;
    const { error } = await sb.from("envelope_budgets").upsert(changes, { onConflict: "user_id,envelope,effective_from" });
    btn.disabled = false;
    if (error) { toast(errText(error)); return; }
    await loadBudgets();
    toast(`Saved ${changes.length} target${changes.length === 1 ? "" : "s"}.`);
    render();
  });
}

// ── Upload ─────────────────────────────────────────────────────────────────
// The statement is read here, in the browser: the file never leaves the device. Only the
// lines the person chooses to save go to the database, in one call (save_statement).
let activeJob = null;
let readerMod = null;
const READ_STEPS = ["Opening the file", "Reading the lines", "Sorting every line", "Checking the totals"];

function upload(main) {
  main.innerHTML = `
    <div class="topbar"><h1>Add a statement</h1></div>
    <div class="drop ${activeJob && activeJob.state !== "failed" ? "compact" : ""}" id="drop">
      <h2>${activeJob && activeJob.state !== "failed" ? "Add another statement" : "Drop a statement here"}</h2>
      <p>PDF, CSV or Excel straight from your bank reads best. A clear photo of a printed statement works too: flat on a table, in good light, the page filling the frame.</p>
      <div class="btns">
        <label class="btn">Choose a file<input type="file" id="file" class="sr-only" accept=".pdf,.csv,.xls,.xlsx,.jpg,.jpeg,.png,.webp,application/pdf,image/*"></label>
        <label class="btn ghost">Take a photo<input type="file" id="cam" class="sr-only" accept="image/*" capture="environment"></label>
      </div>
      <p class="private-note">${icon("lock")}Read on this device. Nothing is saved until you check it and press Save.</p>
    </div>
    <div id="job"></div>
    <section class="section"><h2>Your statements</h2>
      ${S.uploads.length ? `<div class="table-wrap" style="margin-top:12px"><table>
        <thead><tr><th>File</th><th>Period</th><th class="num">Lines</th><th>Totals check</th></tr></thead>
        <tbody>${S.uploads.map((u) => `<tr>
          <td>${esc(u.filename)}<span class="sub">${esc(u.bank_detected || "")}, added ${fmtDate(u.created_at)}</span></td>
          <td>${u.period_start ? `${fmtDate(u.period_start)} to ${fmtDate(u.period_end)}` : ""}</td>
          <td class="num">${u.tx_count ?? ""}</td>
          <td>${u.reconciled === true ? `<span class="status-pill ok">✓ Matches the bank's totals</span>`
               : u.reconciled === false ? `<span class="status-pill warn">! Does not match: out ${f(u.parsed_debit)} read, ${f(u.stated_debit)} printed</span>`
               : `<span class="muted small">No totals printed to check</span>`}</td></tr>`).join("")}</tbody></table></div>`
      : `<p class="muted" style="margin-top:8px">No statements yet. Your first one sets up the months on Home.</p>`}
    </section>`;
  const drop = $("#drop");
  const pick = (file) => file && send(file);
  $("#file").addEventListener("change", (e) => pick(e.target.files[0]));
  $("#cam").addEventListener("change", (e) => pick(e.target.files[0]));
  drop.addEventListener("dragover", (e) => { e.preventDefault(); drop.classList.add("drag"); });
  drop.addEventListener("dragleave", () => drop.classList.remove("drag"));
  drop.addEventListener("drop", (e) => { e.preventDefault(); drop.classList.remove("drag"); pick(e.dataTransfer.files[0]); });
  if (activeJob) showJob(activeJob);
}

function showJob(j) {
  const box = $("#job");
  if (!box) return;
  if (j.state === "reading" || j.state === "saving") {
    const at = j.state === "saving" ? READ_STEPS.length : j.step;
    box.innerHTML = `<div class="job" role="status"><strong>${esc(j.state === "saving" ? "Saving the lines" : j.message)}</strong>
      <p class="small muted">${esc(j.file)}</p>
      <ol class="steps">${READ_STEPS.map((x, i) => `<li class="${i < at ? "done" : i === at ? "now" : ""}">${x}</li>`).join("")}
      ${j.state === "saving" ? `<li class="now">Saving to your account</li>` : ""}</ol></div>`;
  } else if (j.state === "preview") box.innerHTML = previewCard(j);
  else if (j.state === "done") {
    const r = j.saved;
    box.innerHTML = `<div class="job ok" role="status"><strong>Saved ${r.inserted} line${r.inserted === 1 ? "" : "s"} from ${esc(j.file)}</strong>
      <ul>${r.duplicates ? `<li>${r.duplicates} line${r.duplicates === 1 ? " was" : "s were"} already here and skipped.</li>` : ""}
        ${r.inserted === 0 ? "<li>Every line in this statement was already saved, so nothing changed.</li>" : ""}</ul>
      <div class="form-actions">${r.review ? `<a class="btn" href="#/review">Review ${r.review} line${r.review === 1 ? "" : "s"}</a>` : ""}<a class="btn ghost" href="#/overview">See Home</a></div></div>`;
  } else {
    box.innerHTML = `<div class="job fail" role="alert"><strong>Could not read ${esc(j.file)}</strong><p class="small" style="margin-top:6px">${esc(j.message)}</p></div>`;
  }
  $("#pv-save")?.addEventListener("click", saveRead);
  $("#pv-drop")?.addEventListener("click", () => { activeJob = null; showJob({ state: "none" }); $("#job").innerHTML = ""; });
}

function previewCard(j) {
  const r = j.result, rec = r.reconciliation, meta = r.statement_meta;
  const byEnv = {};
  for (const t of r.transactions) if (t.tx_type === "debit") byEnv[t.envelope] = (byEnv[t.envelope] || 0) + t.amount;
  const top = Object.entries(byEnv).sort((a, b) => b[1] - a[1]).slice(0, 5);
  const lines = [...r.transactions].sort((a, b) => a.line_no - b.line_no);
  const envName = (slug) => S.env[slug]?.name || slug;
  return `<div class="preview" aria-labelledby="pv-h">
    <div class="preview-head"><div><h2 id="pv-h">${r.tx_count} lines read</h2>
      <p class="meta">${esc(j.file)}${r.bank_detected ? `, ${esc(r.bank_detected)}` : ""}${meta.account_number ? `, account ending ${esc(String(meta.account_number).slice(-4))}` : ""}. ${fmtDate(r.period_start)} to ${fmtDate(r.period_end)}.</p></div>
      <div class="form-actions" style="margin:0"><button type="button" class="btn ghost" id="pv-drop">Discard</button><button type="button" class="btn" id="pv-save">Save ${r.tx_count} lines</button></div></div>
    <div class="pv-figs">
      <div><span class="l">Money out</span><span class="fig">${f(rec.parsed_debit)}</span></div>
      <div><span class="l">Money in</span><span class="fig">${f(rec.parsed_credit)}</span></div>
      <div><span class="l">To check after saving</span><span class="fig">${r.needs_review}</span></div>
    </div>
    ${rec.matches === true ? `<div class="check ok">${icon("check")}<p><b>Adds up.</b> Money in and out match the totals the bank printed, so no line was missed or counted twice.</p></div>`
      : rec.matches === false ? `<div class="check warn">${icon("alert")}<p><b>Does not add up.</b> Read ${f(rec.parsed_debit)} out and ${f(rec.parsed_credit)} in; the bank printed ${f(rec.stated_debit)} and ${f(rec.stated_credit)}. Compare a few lines below with the statement before saving.</p></div>`
      : `<div class="check warn">${icon("alert")}<p><b>No printed totals to check against.</b> Glance over the lines below before saving.</p></div>`}
    ${(r.warnings || []).filter((w) => !/do not add up/.test(w)).map((w) => `<p class="small muted" style="margin-top:8px">${esc(w)}</p>`).join("")}
    ${top.length ? `<h3 style="margin-top:20px">Biggest categories</h3><ul class="subs" style="margin-top:8px">${top.map(([e, v]) => `<li><b>${esc(envName(e))}</b><span class="fig">${f(v)}</span></li>`).join("")}</ul>` : ""}
    <details class="pv-lines"><summary>See every line</summary>
      <div class="table-wrap" style="margin-top:10px"><table><thead><tr><th>Date</th><th>Narration</th><th>Category</th><th class="num">Amount</th></tr></thead>
      <tbody>${lines.map((t) => `<tr><td>${fmtDate(t.tx_date)}</td><td><span class="desc">${esc(t.description)}</span></td>
        <td>${esc(envName(t.envelope))}${t.envelope_confidence < 0.6 ? ` <span class="sub">to check</span>` : ""}</td>
        <td class="num ${t.tx_type === "credit" ? "money-in" : "money-out"}">${t.tx_type === "credit" ? "+" : ""}${f(t.amount)}</td></tr>`).join("")}</tbody></table></div>
    </details></div>`;
}

async function send(file) {
  if (file.size > 25 * 1024 * 1024) { toast("That file is over 25 MB. Export a shorter period or a smaller photo."); return; }
  activeJob = { state: "reading", file: file.name, message: READ_STEPS[0], step: 0 };
  showJob(activeJob);
  const onProgress = (msg) => {
    if (!activeJob || activeJob.state !== "reading") return;
    const i = /sorting/i.test(msg) ? 2 : /reading the lines|reading the (photo|pages)|ocr/i.test(msg) ? 1 : 0;
    activeJob.step = Math.max(activeJob.step, i); activeJob.message = msg; showJob(activeJob);
  };
  try {
    if (!readerMod) {
      const [p, b] = await Promise.all([import("./reader/pipeline.js"), import("./reader/browser.js")]);
      readerMod = { readStatement: p.readStatement, libs: b.browserLibs };
    }
    const groups = Object.fromEntries(S.envList.filter((e) => e.owner_id).map((e) => [e.slug, e.grp]));
    const result = await readerMod.readStatement(file, readerMod.libs, { settings: S.settings, rules: S.rules, groups }, onProgress);
    activeJob = { state: "preview", file: file.name, size: file.size, ext: (file.name.split(".").pop() || "").toLowerCase(), result };
  } catch (e) {
    console.error(e);
    activeJob = { state: "failed", file: file.name, message: e?.message || "Reading failed. Try the file again." };
  }
  if (route().name === "upload") showJob(activeJob);
  else toast(activeJob.state === "preview" ? `Read ${activeJob.result.tx_count} lines from ${file.name}. Open Add statement to save them.` : `Could not read ${file.name}.`);
}

async function saveRead() {
  const j = activeJob;
  if (!j || j.state !== "preview") return;
  const r = j.result, meta = r.statement_meta, rec = r.reconciliation;
  const keep = ["tx_date", "value_date", "description", "raw_desc", "amount", "tx_type", "balance", "reference", "channel", "merchant", "bank",
    "category", "confidence", "classified_by", "is_recurring", "recurring_group", "fingerprint", "envelope", "envelope_source", "envelope_confidence", "line_no"];
  const payload = {
    file_name: j.file, file_type: j.ext || "pdf", size_kb: Math.round(j.size / 1024), bank: r.bank_detected,
    account_number: meta.account_number, account_name: meta.account_name, period_start: r.period_start, period_end: r.period_end,
    stated_debit: rec.stated_debit, stated_credit: rec.stated_credit, parsed_debit: rec.parsed_debit, parsed_credit: rec.parsed_credit,
    opening_balance: meta.opening_balance, closing_balance: meta.closing_balance, reconciled: rec.matches,
    rows: r.transactions.map((t) => Object.fromEntries(keep.map((k) => [k, t[k] ?? null]))),
  };
  activeJob = { ...j, state: "saving" }; showJob(activeJob);
  try {
    const { data, error } = await sb.rpc("save_statement", { p: payload });
    if (error) throw error;
    // a statement whose every line was already saved leaves no record behind
    if (data.inserted === 0) await sb.from("statement_uploads").delete().eq("id", data.upload_id);
    await Promise.all([loadTx(), loadUploads(), loadAccounts()]);
    S.month = S.months[S.months.length - 1] || S.month;
    const review = S.tx.filter((t) => t.upload_id === data.upload_id && needsReview(t)).length;
    activeJob = { state: "done", file: j.file, saved: { ...data, review } };
  } catch (e) {
    activeJob = { ...j, state: "preview" };
    toast(errText(e));
  }
  if (route().name === "upload") render();
}

// ── Settings ───────────────────────────────────────────────────────────────
function settings(main, r) {
  const st = S.settings;
  const custom = S.envList.filter((e) => e.owner_id);
  main.innerHTML = `
    <div class="topbar"><h1>Settings</h1></div>
    <form id="set">
      <section class="section" id="pay"><h2>Pay and safety</h2>
        <p class="lead">Your usual take-home separates salary from bonuses, and the floor is the lowest your spending account should go.</p>
        <div class="form-grid">
          <label class="field">Monthly take-home pay<input type="number" min="0" step="any" name="base_salary" value="${st.base_salary ?? ""}" required></label>
          <label class="field">Pay day<input type="number" min="1" max="31" name="pay_day" value="${st.pay_day ?? ""}"><span class="hint">Day of the month salary arrives.</span></label>
          <label class="field">Balance floor<input type="number" min="0" step="any" name="balance_floor" value="${st.balance_floor ?? 0}"></label>
          <label class="field">Currency<select name="currency">${["NGN", "GHS", "KES", "ZAR", "USD", "GBP", "EUR"].map((c) => `<option ${c === cur() ? "selected" : ""}>${c}</option>`).join("")}</select></label>
        </div>
      </section>

      <section class="section" id="rent"><h2>Rent</h2>
        <p class="lead">Rent in Lagos is often paid a year at a time. VenaNow turns it into a monthly amount to set aside and keeps the rent target in step.</p>
        <div class="form-grid">
          <label class="field">Rent amount<input type="number" min="0" step="any" name="rent_amount" value="${st.rent_amount ?? ""}"></label>
          <label class="field">Paid<select name="rent_frequency">${[["none", "No rent"], ["monthly", "Monthly"], ["quarterly", "Every 3 months"], ["biannual", "Every 6 months"], ["yearly", "Yearly"]].map(([v, l]) => `<option value="${v}" ${v === (st.rent_frequency || "none") ? "selected" : ""}>${l}</option>`).join("")}</select></label>
          <label class="field">Paid from<select name="rent_paid_from"><option value="account" ${st.rent_paid_from !== "savings" ? "selected" : ""}>This spending account</option><option value="savings" ${st.rent_paid_from === "savings" ? "selected" : ""}>Savings</option></select>
            <span class="hint">From savings: rent is left out of monthly spending and tracked through your rent pot goal.</span></label>
          <label class="field">Next due<input type="date" name="rent_next_due" value="${st.rent_next_due ?? ""}"></label>
        </div>
        <p class="calc" id="rent-calc"></p>
      </section>

      <section class="section" id="reading"><h2>Reading your statements</h2>
        <p class="lead">Your name as the bank prints it lets VenaNow spot transfers between your own accounts and to family who share your surname.</p>
        <div class="form-grid">
          <label class="field">Name on your statements<input type="text" name="holder_name" value="${esc(st.holder_name ?? "")}" placeholder="As printed, e.g. ADEBAYO TOLULOPE GRACE" autocomplete="off"></label>
          <label class="field">Family surname<input type="text" name="surname" value="${esc(st.surname ?? "")}" autocomplete="off"></label>
          <label class="field">Small transfer limit<input type="number" min="0" step="any" name="small_transfer_limit" value="${st.small_transfer_limit ?? 10000}">
            <span class="hint">Unnamed transfers below this count as transport and vendors; larger ones as transfers to people.</span></label>
        </div>
      </section>

      <section class="section" id="windfall"><h2>Bonus and windfall split</h2>
        <p class="lead">How to share out money above your usual pay. The four parts must add up to 100%.</p>
        <div class="form-grid">
          <label class="field">Goals %<input type="number" min="0" max="100" name="windfall_goal_pct" value="${st.windfall_goal_pct ?? 50}"></label>
          <label class="field">Investments %<input type="number" min="0" max="100" name="windfall_invest_pct" value="${st.windfall_invest_pct ?? 30}"></label>
          <label class="field">Trading %<input type="number" min="0" max="100" name="windfall_trading_pct" value="${st.windfall_trading_pct ?? 10}"></label>
          <label class="field">Fun %<input type="number" min="0" max="100" name="windfall_fun_pct" value="${st.windfall_fun_pct ?? 10}"></label>
        </div>
        <p class="calc" id="wf-calc"></p>
      </section>
      <div class="form-actions"><button class="btn" type="submit">Save settings</button><span class="err" id="set-err" role="alert"></span></div>
    </form>

    <section class="section" id="categories"><h2>Your categories</h2>
      <p class="lead">Add categories of your own. They appear everywhere you choose a category and can have a budget.</p>
      ${custom.length ? `<ul class="list">${custom.map((e) => `<li><span>${esc(e.name)} <span class="muted small">${GROUP_NAMES[e.grp]}</span></span>
        <button class="btn ghost small" data-rename="${e.slug}">Rename</button></li>`).join("")}</ul>` : `<p class="muted">None yet.</p>`}
      <form id="newcat" class="form-grid" style="margin-top:12px;align-items:end">
        <label class="field">Name<input type="text" name="name" maxlength="60" required></label>
        <label class="field">Group<select name="grp"><option value="needs">Needs</option><option value="wants" selected>Wants</option><option value="debt">Debt</option><option value="savings">Savings</option></select></label>
        <div><button class="btn ghost" type="submit">Add category</button></div>
      </form>
    </section>

    <section class="section" id="rules"><h2>Your rules</h2>
      <p class="lead">Created when you choose "All similar lines". Each statement you add follows these first. Removing a rule leaves lines already changed as they are.</p>
      ${S.rules.length ? `<ul class="list">${S.rules.map((x) => `<li><span>Description contains <code>${esc(unescapeRule(x.pattern))}</code>
          ${x.tx_type ? `<span class="muted small">(money ${x.tx_type === "debit" ? "out" : "in"})</span>` : ""} goes to <strong>${esc(S.env[x.envelope]?.name || x.envelope)}</strong></span>
          <button class="btn danger small" data-delrule="${x.id}">Remove</button></li>`).join("")}</ul>` : `<p class="muted">No rules yet. Change a category and choose "All similar lines" to make one.</p>`}
    </section>

    <section class="section" id="goals"><h2>Goals</h2>
      <p class="lead">Track a rent pot, an emergency fund or anything you are saving towards. Update the amount saved as it grows.</p>
      ${S.goals.length ? `<ul class="list">${S.goals.map((g) => `<li style="flex-wrap:wrap">
          <span style="flex:1 1 220px"><strong>${esc(g.name)}</strong><span class="muted small"> ${f(g.target_amount)}${g.target_date ? ` by ${fmtDate(g.target_date)}` : ""}${g.goal_type === "rent_pot" ? ", rent pot" : ""}</span></span>
          <label class="field" style="flex-direction:row;align-items:center;gap:8px">Saved<input type="number" min="0" step="any" value="${g.current_amount ?? 0}" data-goalamt="${g.id}" style="max-width:150px"></label>
          <button class="btn ghost small" data-goalsave="${g.id}">Update</button>
          <button class="btn danger small" data-goaldel="${g.id}">Remove</button></li>`).join("")}</ul>` : ""}
      <form id="newgoal" class="form-grid" style="margin-top:12px;align-items:end">
        <label class="field">Name<input type="text" name="name" maxlength="80" required placeholder="Rent 2027"></label>
        <label class="field">Type<select name="goal_type"><option value="rent_pot">Rent pot</option><option value="emergency_fund">Emergency fund</option><option value="house">House</option><option value="other" selected>Other</option></select></label>
        <label class="field">Target<input type="number" min="1" step="any" name="target_amount" required></label>
        <label class="field">Saved so far<input type="number" min="0" step="any" name="current_amount" value="0"></label>
        <label class="field">Target date<input type="date" name="target_date"></label>
        <div><button class="btn ghost" type="submit">Add goal</button></div>
      </form>
    </section>`;

  const form = $("#set");
  const calc = () => {
    const amt = Number(form.rent_amount.value) || 0, fq = form.rent_frequency.value;
    const mo = monthlyRent(amt, fq);
    $("#rent-calc").innerHTML = fq === "none" || !amt ? "No rent target." :
      `Set aside <strong>${f(mo)}</strong> a month${form.rent_paid_from.value === "savings" ? " into your rent pot" : ""}.`;
    const tot = ["windfall_goal_pct", "windfall_invest_pct", "windfall_trading_pct", "windfall_fun_pct"].reduce((s, k) => s + (Number(form[k].value) || 0), 0);
    const extra = Math.max(0, ...S.months.slice(-1).map((m) => monthTotals(S.tx, S.env, S.budgets, m).salary - (Number(form.base_salary.value) || 0)));
    $("#wf-calc").innerHTML = tot !== 100 ? `<span class="err">These add up to ${tot}%. Make them add up to 100%.</span>`
      : extra > 0 ? `Last month's pay was ${f(extra)} above your usual. This split puts <strong>${f(extra * form.windfall_goal_pct.value / 100)}</strong> into goals, <strong>${f(extra * form.windfall_invest_pct.value / 100)}</strong> into investments, <strong>${f(extra * form.windfall_trading_pct.value / 100)}</strong> into trading and <strong>${f(extra * form.windfall_fun_pct.value / 100)}</strong> to enjoy.`
      : "Adds up to 100%.";
  };
  form.addEventListener("input", calc);
  calc();
  form.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const fd = new FormData(form), err = $("#set-err"), num = (k) => (fd.get(k) === "" ? null : Number(fd.get(k)));
    err.textContent = "";
    const row = {
      base_salary: num("base_salary") ?? 0, pay_day: num("pay_day"), balance_floor: num("balance_floor") ?? 0, currency: fd.get("currency"),
      rent_amount: num("rent_amount"), rent_frequency: fd.get("rent_frequency"), rent_paid_from: fd.get("rent_paid_from"),
      rent_next_due: fd.get("rent_next_due") || null,
      holder_name: String(fd.get("holder_name") || "").trim().toUpperCase() || null,
      surname: String(fd.get("surname") || "").trim().toUpperCase() || null,
      small_transfer_limit: num("small_transfer_limit") ?? 10000,
      windfall_goal_pct: num("windfall_goal_pct") ?? 0, windfall_invest_pct: num("windfall_invest_pct") ?? 0,
      windfall_trading_pct: num("windfall_trading_pct") ?? 0, windfall_fun_pct: num("windfall_fun_pct") ?? 0,
      onboarded: true, updated_at: new Date().toISOString(),
    };
    if (row.windfall_goal_pct + row.windfall_invest_pct + row.windfall_trading_pct + row.windfall_fun_pct !== 100) { err.textContent = "Make the windfall split add up to 100%."; return; }
    if (row.pay_day != null && (row.pay_day < 1 || row.pay_day > 31)) { err.textContent = "Pay day must be between 1 and 31."; return; }
    if (row.rent_frequency !== "none" && !row.rent_amount) { err.textContent = "Enter the rent amount, or choose No rent."; return; }
    if (row.holder_name && !row.surname) row.surname = row.holder_name.split(/\s+/)[0];
    const { error } = await sb.from("user_settings").upsert({ user_id: S.profile.id, ...row }, { onConflict: "user_id" });
    if (error) { err.textContent = errText(error); return; }
    await Promise.all([loadSettings(), loadBudgets()]);
    toast("Settings saved. New statements will use them.");
    render();
  });

  $("#newcat").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const fd = new FormData(ev.target);
    const { error } = await sb.rpc("create_category", { p_name: String(fd.get("name")).trim(), p_group: fd.get("grp"), p_kind: fd.get("grp") === "savings" ? "save" : "spend" });
    if (error) { toast(errText(error)); return; }
    await loadEnvelopes();
    toast(`Added ${fd.get("name")}.`);
    render();
  });
  // Rename in place: the row becomes a small form (no browser prompt, which embedded pages block)
  $$("[data-rename]").forEach((b) => b.addEventListener("click", () => {
    const e = S.env[b.dataset.rename], li = b.closest("li");
    li.innerHTML = `<form class="form-actions" style="margin:0;flex:1">
      <label class="sr-only" for="rn-${e.slug}">New name for ${esc(e.name)}</label>
      <input id="rn-${e.slug}" type="text" maxlength="100" value="${esc(e.name)}" style="flex:1 1 200px">
      <button class="btn small" type="submit">Save name</button><button class="btn ghost small" type="button" data-cancel>Cancel</button></form>`;
    const input = li.querySelector("input");
    input.focus(); input.select();
    li.querySelector("[data-cancel]").addEventListener("click", () => render());
    li.querySelector("form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const name = input.value.trim();
      if (!name || name === e.name) { render(); return; }
      const { error } = await sb.from("envelopes").update({ name: name.slice(0, 100) }).eq("slug", e.slug);
      if (error) { toast(errText(error)); return; }
      await loadEnvelopes(); toast(`Renamed to ${name}.`); render();
    });
  }));
  $$("[data-delrule]").forEach((b) => b.addEventListener("click", async () => {
    const { error } = await sb.from("envelope_rules").delete().eq("id", b.dataset.delrule);
    if (error) { toast(errText(error)); return; }
    await loadRules(); toast("Rule removed. Lines it changed keep their category."); render();
  }));
  $("#newgoal").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const fd = new FormData(ev.target);
    const { error } = await sb.from("goals").insert({ user_id: S.profile.id, name: String(fd.get("name")).trim(), goal_type: fd.get("goal_type"),
      target_amount: Number(fd.get("target_amount")), current_amount: Number(fd.get("current_amount") || 0), target_date: fd.get("target_date") || null, is_completed: false });
    if (error) { toast(errText(error)); return; }
    await loadGoals(); toast(`Added ${fd.get("name")}.`); render();
  });
  $$("[data-goalsave]").forEach((b) => b.addEventListener("click", async () => {
    const id = b.dataset.goalsave, g = S.goals.find((x) => x.id === id);
    const v = Number($(`[data-goalamt="${id}"]`).value || 0);
    const { error } = await sb.from("goals").update({ current_amount: v, is_completed: v >= Number(g.target_amount), updated_at: new Date().toISOString() }).eq("id", id);
    if (error) { toast(errText(error)); return; }
    await loadGoals(); toast(`Updated ${g.name}.`); render();
  }));
  $$("[data-goaldel]").forEach((b) => b.addEventListener("click", async () => {
    const { error } = await sb.from("goals").delete().eq("id", b.dataset.goaldel);
    if (error) { toast(errText(error)); return; }
    await loadGoals(); toast("Goal removed."); render();
  }));
  if (r.anchor) document.getElementById(r.anchor)?.scrollIntoView();
}

// ── Boot ───────────────────────────────────────────────────────────────────
try { const t = localStorage.getItem("vn-theme"); if (t) document.documentElement.dataset.theme = t; } catch { /* storage off */ }

let resizeTimer;
addEventListener("resize", () => {
  clearTimeout(resizeTimer);
  resizeTimer = setTimeout(() => { if (route().name === "overview" && $("#trend")) drawTrend(); }, 150);
});
addEventListener("hashchange", () => { if (S.profile) { render(); $("#main")?.focus({ preventScroll: true }); scrollTo(0, 0); } });

async function start(session) {
  S.session = session;
  // Tidy the address after coming back from Google or an emailed link
  if (/(^|[#&?])(access_token|refresh_token|error_description|error)=/.test(location.hash + location.search)) {
    history.replaceState(null, "", location.pathname + (session ? "#/overview" : ""));
  }
  if (!session) {
    S.profile = null;
    renderAuth("in", signInProblem ? `Google sign-in did not finish: ${signInProblem}. Try again, or use your email.` : "");
    signInProblem = null;
    return;
  }
  app.innerHTML = `<p style="padding:24px">Loading your money</p>`;
  try { await loadAll(); render(); }
  catch (e) {
    app.innerHTML = `<div class="empty" style="margin:24px"><h2>Could not load your data</h2><p>${esc(errText(e))}</p>
      <button class="btn" data-reload>Try again</button></div>`;
    $("[data-reload]").addEventListener("click", () => location.reload());
  }
}

let booted = false;
sb.auth.onAuthStateChange((event, session) => {
  if (event === "TOKEN_REFRESHED") { S.session = session; return; }
  if (event === "SIGNED_IN" && booted && S.profile) return;   // tab refocus
  booted = true;
  start(session);
});
