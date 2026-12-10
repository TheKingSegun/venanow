// app.js: VenaNow web app. Reads and edits data directly in Supabase under row
// level security with the person's own sign-in; only statement reading goes to the API.

import {
  SPEND_GROUPS, GROUP_NAMES, monthOf, monthLabel, money, shortMoney, monthsIn, budgetFor, monthTotals,
  trend, flags, needsReview, guessMatch, similarLines, unescapeRule, monthlyRent, fmtDate, planSkip,
} from "./calc.js";
import { lineChart, chartTable } from "./chart.js";

const cfg = window.VENANOW_CONFIG || {};
const app = document.getElementById("app");
const dlg = document.getElementById("dlg");

if (!cfg.supabaseUrl || !cfg.supabaseKey || !window.supabase) {
  app.innerHTML = `<div class="empty" style="margin:24px"><h2>VenaNow is not set up yet</h2>
    <p>Copy config.example.js to config.js and fill in the Supabase URL, publishable key and API address.</p></div>`;
  throw new Error("Missing config");
}
const sb = window.supabase.createClient(cfg.supabaseUrl, cfg.supabaseKey);

// ── State ──────────────────────────────────────────────────────────────────
const S = {
  session: null, profile: null, settings: {}, env: {}, envList: [], tx: [], budgets: [], goals: [],
  uploads: [], rules: [], accounts: [], months: [], month: null,
  trendMode: "plan", trendPicks: [], showTable: false, txLimit: 100,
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

const TX_COLS = "id,account_id,upload_id,tx_date,description,raw_description,amount,tx_type,balance,merchant,channel,envelope,envelope_source,envelope_confidence,reviewed_at,statement_line";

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
  const { data, error } = await sb.from("envelope_rules").select("id,envelope,pattern,tx_type,priority,note,created_at").order("priority").order("created_at");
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

async function loadAll() {
  const { data: profile, error } = await sb.from("users").select("id,email,full_name,currency").eq("auth_id", S.session.user.id).maybeSingle();
  if (error) throw error;
  S.profile = profile;
  if (!profile) return;
  await Promise.all([loadEnvelopes(), loadBudgets(), loadRules(), loadSettings(), loadGoals(), loadUploads(), loadAccounts(), loadTx()]);
}

// ── Auth ───────────────────────────────────────────────────────────────────
function renderAuth(mode = "in", note = "") {
  app.innerHTML = `
  <div class="auth">
    <section class="auth-story">
      <a class="brand" href="#"><b>VenaNow</b><span>money, read properly</span></a>
      <div>
        <h1>Know where every naira went last month.</h1>
        <ul style="margin-top:28px">
          <li>Upload your bank's PDF or snap a photo of a printed statement.</li>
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
const VIEWS = [
  ["overview", "Overview", "Overview"],
  ["review", "Review", "Review"],
  ["transactions", "Transactions", "Lines"],
  ["budgets", "Budgets", "Budgets"],
  ["upload", "Add statement", "Add"],
  ["settings", "Settings", "Settings"],
];

function route() {
  const h = location.hash.replace(/^#\/?/, "");
  const [path, qs = ""] = h.split("?");
  const [name, anchor] = path.split("#");
  return { name: VIEWS.some((v) => v[0] === name) ? name : "overview", params: new URLSearchParams(qs), anchor };
}

function renderShell() {
  app.innerHTML = `
  <div class="shell">
    <nav class="side" aria-label="Main">
      <a class="brand" href="#/overview"><b>VenaNow</b></a>
      <div class="nav" id="nav"></div>
      <div class="side-foot">
        <span class="muted">${esc(S.profile?.email || "")}</span>
        <button type="button" id="theme">Switch light or dark</button>
        <button type="button" id="signout">Sign out</button>
      </div>
    </nav>
    <main class="main" id="main" tabindex="-1"></main>
  </div>`;
  $("#signout").addEventListener("click", () => sb.auth.signOut());
  $("#theme").addEventListener("click", () => {
    const dark = document.documentElement.dataset.theme
      ? document.documentElement.dataset.theme === "dark"
      : matchMedia("(prefers-color-scheme: dark)").matches;
    document.documentElement.dataset.theme = dark ? "light" : "dark";
    try { localStorage.setItem("vn-theme", document.documentElement.dataset.theme); } catch { /* storage off */ }
    render();
  });
}

function renderNav(active) {
  const pending = S.tx.filter(needsReview).length;
  $("#nav").innerHTML = VIEWS.map(([k, long, shortName]) => `
    <a href="#/${k}" ${k === active ? 'aria-current="page"' : ""}>
      <span><span class="label-long">${long}</span><span class="mobile-only">${shortName}</span></span>
      ${k === "review" && pending ? `<span class="count" aria-label="${pending} to review">${pending}</span>` : ""}
    </a>`).join("");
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
  ({ overview, review, transactions, budgets, upload, settings })[r.name](main, r);
}

// ── Overview ───────────────────────────────────────────────────────────────
function overview(main) {
  if (!S.months.length) {
    main.innerHTML = `<div class="topbar"><h1>Overview</h1></div>
      <div class="empty"><h2>Add your first statement</h2>
      <p>Upload a PDF, CSV or Excel statement from your bank, or take a photo of a printed one.</p>
      <a class="btn" href="#/upload">Add a statement</a></div>`;
    return;
  }
  const skip = planSkip(S.settings);
  const m = monthTotals(S.tx, S.env, S.budgets, S.month, skip);
  const diff = m.plan - m.spent;
  const head = m.plan > 0
    ? `You spent <span class="amt">${f(m.spent)}</span> in ${monthLabel(S.month).split(" ")[0]}, <span class="amt">${f(Math.abs(diff))}</span> ${diff >= 0 ? "less" : "more"} than you planned.`
    : `You spent <span class="amt">${f(m.spent)}</span> in ${monthLabel(S.month)}.`;
  const prevM = S.months[S.months.indexOf(S.month) - 1];
  const prev = prevM ? monthTotals(S.tx, S.env, S.budgets, prevM, skip) : null;
  const bits = [];
  if (prev) {
    const d = m.spent - prev.spent;
    bits.push(`That is <strong>${f(Math.abs(d))} ${d >= 0 ? "more" : "less"}</strong> than ${monthLabel(prevM, "short")}.`);
  }
  if (m.income) bits.push(`Money in: <strong>${f(m.income)}</strong>${m.salary && m.salary !== m.income ? `, of which salary ${f(m.salary)}` : ""}.`);
  if (m.saved) bits.push(`Moved to savings: <strong>${f(m.saved)}</strong>.`);
  if (m.claimable) bits.push(`Claimable from work: <strong>${f(m.claimable)}</strong>.`);
  if (skip.includes("rent")) bits.push(`Rent is paid from savings, so it is not counted here.`);

  const fl = flags({ tx: S.tx, env: S.env, budgets: S.budgets, settings: S.settings, goals: S.goals,
    uploads: S.uploads, month: S.month, months: S.months, cur: cur() });

  main.innerHTML = `
    <div class="topbar"><h1 class="sr-only">Overview</h1>${monthSelect()}<a class="btn ghost" href="#/upload">Add a statement</a></div>
    ${!S.settings.onboarded ? `<div class="job" style="margin:0 0 20px"><strong>Set your pay and rent</strong>
      <p class="small" style="margin-top:4px">Your take-home pay, rent and name as printed on statements make the plan and the categories accurate. <a href="#/settings">Open settings</a>.</p></div>` : ""}
    <section class="hero">
      <p class="headline">${head}</p>
      <p class="subline">${bits.join(" ")}</p>
    </section>

    <section class="panel" aria-labelledby="trend-h">
      <div class="panel-head">
        <div><h2 id="trend-h">Spending per month</h2><p>Money out on needs, wants and debt. Savings and transfers between your own accounts are left out.</p></div>
        <div class="seg" role="group" aria-label="Show">
          <button type="button" data-tm="plan" aria-pressed="${S.trendMode === "plan"}">Total and plan</button>
          <button type="button" data-tm="groups" aria-pressed="${S.trendMode === "groups"}">Needs, wants, debt</button>
          <button type="button" data-tm="env" aria-pressed="${S.trendMode === "env"}">Categories</button>
        </div>
      </div>
      <div id="trend-chips"></div>
      <div id="trend"></div>
      <p class="small" style="margin-top:10px"><button type="button" class="linkish" id="trend-table">${S.showTable ? "Hide the table" : "Show as a table"}</button></p>
      <div id="trend-tbl" ${S.showTable ? "" : "hidden"}></div>
    </section>

    <div class="grid-2">
      <section class="panel" aria-labelledby="flags-h">
        <div class="panel-head"><div><h2 id="flags-h">Flags for ${monthLabel(S.month)}</h2><p>What needs your attention, most serious first.</p></div></div>
        <ul class="flags">${fl.map((x) => `
          <li class="flag ${x.level}">
            <span class="ic" aria-hidden="true">${x.level === "good" ? "✓" : "!"}</span>
            <div><h3><span class="sr-only">${x.level === "bad" ? "Problem: " : x.level === "warn" ? "Check: " : "Good: "}</span>${esc(x.title)}</h3>
              <p>${esc(x.body)}</p>${x.action ? `<p class="act"><a href="${x.action.href}">${esc(x.action.label)}</a></p>` : ""}</div>
          </li>`).join("") || `<li class="muted">No spending recorded for this month.</li>`}
        </ul>
      </section>
      <section class="panel" aria-labelledby="where-h">
        <div class="panel-head"><div><h2 id="where-h">Where it went</h2><p>Each bar is the month's spending. The dark tick is the target.</p></div></div>
        ${whereItWent(m, skip)}
      </section>
    </div>
    ${goalsBlock()}`;

  bindMonth();
  $$("[data-tm]").forEach((b) => b.addEventListener("click", () => { S.trendMode = b.dataset.tm; render(); }));
  $("#trend-table").addEventListener("click", () => { S.showTable = !S.showTable; render(); });
  drawTrend();
}

function whereItWent(m, skip) {
  const rows = Object.entries(m.byEnv).map(([slug, a]) => ({ slug, a, t: skip.includes(slug) ? 0 : budgetFor(S.budgets, slug, S.month) }))
    .sort((x, y) => y.a - x.a);
  if (!rows.length) return `<p class="muted">No spending this month.</p>`;
  const max = Math.max(...rows.map((r) => Math.max(r.a, r.t)));
  return `<ul class="bars">${rows.slice(0, 12).map((r) => {
    const over = r.t > 0 && r.a > r.t;
    return `<li class="bar-row">
      <a class="name" href="#/transactions?month=${S.month}&env=${r.slug}">${esc(S.env[r.slug]?.name || r.slug)}</a>
      <span class="bar-track" title="${esc(S.env[r.slug]?.name)}: ${f(r.a)}${r.t ? ` of ${f(r.t)}` : ""}">
        <span class="bar-fill" style="width:${(r.a / max) * 100}%"></span>
        ${r.t ? `<span class="bar-target" style="left:calc(${(r.t / max) * 100}% - 1px)"></span>` : ""}
      </span>
      <span class="val">${f(r.a)}${over ? `<br><span class="over small">▲ ${fs(r.a - r.t)} over</span>` : r.t ? `<br><span class="muted small">of ${fs(r.t)}</span>` : `<br><span class="muted small">no target</span>`}</span>
    </li>`;
  }).join("")}</ul>${rows.length > 12 ? `<p class="small muted" style="margin-top:12px">${rows.length - 12} smaller ${rows.length - 12 === 1 ? "category" : "categories"} not shown. <a href="#/transactions?month=${S.month}">See all lines</a>.</p>` : ""}`;
}

function goalsBlock() {
  const open = S.goals.filter((g) => !g.is_completed);
  if (!open.length) return "";
  return `<section class="panel" style="margin-top:20px" aria-labelledby="goals-h">
    <div class="panel-head"><div><h2 id="goals-h">Goals</h2></div><a class="small" href="#/settings#goals">Edit goals</a></div>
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
    series = [{ name: "Spent", color: "var(--s1)", values: tr.total }];
    if (tr.plan.some((v) => v > 0)) series.push({ name: "Plan", color: "var(--text-2)", values: tr.plan, dashed: true });
  } else if (S.trendMode === "groups") {
    series = SPEND_GROUPS.map((g, i) => ({ name: GROUP_NAMES[g], color: SLOTS[i], values: tr.groups[g] }));
  } else {
    // Categories: up to five picks; each keeps its colour slot while picked
    const totals = {};
    for (const t of S.tx) if (S.env[t.envelope] && SPEND_GROUPS.includes(S.env[t.envelope].grp) && t.tx_type === "debit")
      totals[t.envelope] = (totals[t.envelope] || 0) + Number(t.amount);
    const ranked = Object.keys(totals).sort((a, b) => totals[b] - totals[a]);
    if (!S.trendPicks.length) S.trendPicks = ranked.slice(0, 3).map((slug, i) => ({ slug, slot: i }));
    S.trendPicks = S.trendPicks.filter((p) => totals[p.slug]);
    chips.innerHTML = `<div class="chips" role="group" aria-label="Categories to show, up to five">${ranked.map((slug) => {
      const p = S.trendPicks.find((x) => x.slug === slug);
      return `<button type="button" class="chip" data-pick="${slug}" aria-pressed="${!!p}" ${p ? `style="color:${SLOTS[p.slot]}"` : ""}>
        ${p ? `<span class="dot" style="background:${SLOTS[p.slot]}"></span>` : ""}<span style="color:var(--text)">${esc(S.env[slug].name)}</span></button>`;
    }).join("")}</div>`;
    $$("[data-pick]", chips).forEach((b) => b.addEventListener("click", () => {
      const slug = b.dataset.pick, i = S.trendPicks.findIndex((x) => x.slug === slug);
      if (i >= 0) S.trendPicks.splice(i, 1);
      else if (S.trendPicks.length >= 5) { toast("Show up to five categories at once. Remove one first."); return; }
      else {
        const used = S.trendPicks.map((x) => x.slot);
        S.trendPicks.push({ slug, slot: [0, 1, 2, 3, 4].find((s) => !used.includes(s)) });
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

// ── Review queue ───────────────────────────────────────────────────────────
function review(main) {
  const q = S.tx.filter(needsReview).sort((a, b) => b.amount - a.amount);
  main.innerHTML = `
    <div class="topbar"><h1>Review</h1></div>
    <p class="subline" style="margin:-12px 0 20px">These lines could belong in more than one category. Keep the suggestion or change it. When you change one, you can apply it to every similar line, now and in future statements.</p>
    ${q.length ? `<ul class="queue">${q.map((t) => `
      <li class="q-item" data-id="${t.id}">
        <div>
          <p class="desc">${esc(t.description || t.raw_description)}</p>
          <p class="meta">${fmtDate(t.tx_date)}, <span class="num">${f(t.amount)}</span> ${t.tx_type === "debit" ? "out" : "in"}</p>
          <p class="guess">Suggested: <strong>${esc(S.env[t.envelope]?.name || "None")}</strong></p>
        </div>
        <div class="q-actions">
          <button class="btn ghost small" data-keep="${t.id}">Keep ${esc(S.env[t.envelope]?.name || "")}</button>
          <button class="btn small" data-change="${t.id}">Change category</button>
        </div>
      </li>`).join("")}</ul>`
    : `<div class="empty"><h2>Nothing to review</h2><p>Every line has a category you have confirmed or VenaNow is sure about. You can still change any line from Transactions.</p>
       <a class="btn ghost" href="#/transactions">Go to transactions</a></div>`}`;
  $$("[data-keep]").forEach((b) => b.addEventListener("click", async () => {
    b.disabled = true;
    const { error } = await sb.rpc("confirm_category", { p_tx: b.dataset.keep });
    if (error) { toast(errText(error)); b.disabled = false; return; }
    const t = S.tx.find((x) => x.id === b.dataset.keep);
    t.reviewed_at = new Date().toISOString();
    toast(`Kept ${S.env[t.envelope]?.name}.`);
    render();
  }));
  $$("[data-change]").forEach((b) => b.addEventListener("click", () => openRecat(b.dataset.change)));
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
        await sb.rpc("confirm_category", { p_tx: t.id });
        t.reviewed_at = new Date().toISOString();
        dlg.close(); toast(`Kept ${S.env[envSlug].name}.`); render(); return;
      }
      const { data, error } = await sb.rpc("recategorize", { p_tx: t.id, p_envelope: envSlug, p_scope: scope, p_match: scope === "similar" ? match : null });
      if (error) throw error;
      await Promise.all([loadTx(), scope === "similar" ? loadRules() : null]);
      dlg.close();
      const n = data?.lines_changed ?? 1;
      toast(scope === "similar"
        ? `Moved ${n} line${n === 1 ? "" : "s"} to ${S.env[envSlug].name}. Future statements will follow this rule.`
        : `Moved to ${S.env[envSlug].name}.`);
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
  const srcName = { manual: "set by you", user: "your rule", holder: "own account", rule: "", amount: "", category: "" };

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
          ${srcName[t.envelope_source] ? `<span class="src">${srcName[t.envelope_source]}</span>` : ""}</button></td>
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
let activeJob = null;
function upload(main) {
  main.innerHTML = `
    <div class="topbar"><h1>Add a statement</h1></div>
    <div class="drop" id="drop">
      <h2>Drop a statement here</h2>
      <p>PDF, CSV or Excel straight from your bank reads best. A clear photo or scan of a printed statement works too; flatten the page and fill the frame.</p>
      <div class="btns">
        <label class="btn">Choose a file<input type="file" id="file" class="sr-only" accept=".pdf,.csv,.xls,.xlsx,.jpg,.jpeg,.png,.webp,application/pdf,image/*"></label>
        <label class="btn ghost">Take a photo<input type="file" id="cam" class="sr-only" accept="image/*" capture="environment"></label>
      </div>
      <p class="small muted">Up to 15 MB. The file is deleted once it is read; only the lines are kept.</p>
    </div>
    <div id="job"></div>
    <section class="section"><h2>Your statements</h2>
      ${S.uploads.length ? `<div class="table-wrap" style="margin-top:10px"><table>
        <thead><tr><th>File</th><th>Period</th><th class="num">Lines</th><th>Totals check</th></tr></thead>
        <tbody>${S.uploads.map((u) => `<tr>
          <td>${esc(u.filename)}<span class="sub">${esc(u.bank_detected || "")}, added ${fmtDate(u.created_at)}</span></td>
          <td>${u.period_start ? `${fmtDate(u.period_start)} to ${fmtDate(u.period_end)}` : ""}</td>
          <td class="num">${u.tx_count ?? ""}</td>
          <td>${u.reconciled === true ? `<span class="status-pill ok">✓ Matches the bank's totals</span>`
               : u.reconciled === false ? `<span class="status-pill warn">! Does not match: out ${f(u.parsed_debit)} read, ${f(u.stated_debit)} printed</span>`
               : `<span class="muted small">No totals printed to check</span>`}</td></tr>`).join("")}</tbody></table></div>`
      : `<p class="muted" style="margin-top:8px">No statements yet.</p>`}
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
  if (j.state === "working") {
    box.innerHTML = `<div class="job" role="status"><strong>${esc(j.message)}</strong><p class="small muted">${esc(j.file)}. You can leave this page; the statement is saved when reading finishes.</p><div class="progress"><i></i></div></div>`;
  } else if (j.state === "done") {
    const r = j.result;
    box.innerHTML = `<div class="job ok" role="status"><strong>Read ${r.tx_count} lines from ${esc(j.file)}</strong>
      <ul>
        <li>${r.inserted} new line${r.inserted === 1 ? "" : "s"} saved${r.duplicates ? `, ${r.duplicates} already here and skipped` : ""}.</li>
        ${r.reconciled === true ? "<li>The lines add up to the bank's printed totals.</li>" : r.reconciled === false ? "<li>The lines do not add up to the bank's printed totals. Some lines may be missing; check the statement.</li>" : ""}
        ${r.scan_method && r.scan_method !== "text" ? `<li>Read from a ${r.scan_method.startsWith("claude") ? "photo with AI help" : "scan"}. Check amounts against the paper.</li>` : ""}
        ${(r.warnings || []).map((w) => `<li>${esc(w)}</li>`).join("")}
      </ul>
      <div class="form-actions">${r.needs_review ? `<a class="btn" href="#/review">Review ${r.needs_review} line${r.needs_review === 1 ? "" : "s"}</a>` : ""}<a class="btn ghost" href="#/overview">See the overview</a></div></div>`;
  } else {
    box.innerHTML = `<div class="job fail" role="alert"><strong>Could not read ${esc(j.file)}</strong><p class="small" style="margin-top:6px">${esc(j.message)}</p></div>`;
  }
}

async function send(file) {
  if (!cfg.apiUrl) { toast("The statement reader is not set up. Add apiUrl to config.js."); return; }
  if (file.size > 15 * 1024 * 1024) { toast("That file is over 15 MB. Export a shorter period or a smaller photo."); return; }
  activeJob = { state: "working", file: file.name, message: "Uploading" };
  showJob(activeJob);
  try {
    const { data: { session } } = await sb.auth.getSession();
    const fd = new FormData();
    fd.append("file", file);
    const res = await fetch(cfg.apiUrl.replace(/\/$/, "") + "/api/statements/upload", {
      method: "POST", headers: { Authorization: "Bearer " + session.access_token }, body: fd,
    });
    const body = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(body.detail || `Upload failed (${res.status}).`);
    activeJob.message = "Reading your statement";
    showJob(activeJob);
    const started = Date.now();
    for (;;) {
      await new Promise((r) => setTimeout(r, 2000));
      const { data: { session: s2 } } = await sb.auth.getSession();
      const jr = await fetch(cfg.apiUrl.replace(/\/$/, "") + "/api/jobs/" + body.job_id, { headers: { Authorization: "Bearer " + s2.access_token } });
      const job = await jr.json().catch(() => ({}));
      if (!jr.ok) throw new Error(job.detail || "Lost track of the upload. Check Your statements below in a minute.");
      if (job.status === "complete") { activeJob = { state: "done", file: file.name, result: job.result }; break; }
      if (job.status === "failed") throw new Error(job.error || "Reading failed.");
      if (Date.now() - started > 4 * 60 * 1000) throw new Error("Reading is taking longer than expected. Check Your statements below in a few minutes.");
      if (Date.now() - started > 20000) { activeJob.message = "Still reading. Scans and photos take longer"; showJob(activeJob); }
    }
    await Promise.all([loadTx(), loadUploads(), loadAccounts()]);
    S.month = S.months[S.months.length - 1] || S.month;
  } catch (e) {
    activeJob = { state: "failed", file: file.name, message: /Failed to fetch/.test(e.message)
      ? "Could not reach the statement reader. It may be waking up; try again in a minute." : errText(e) };
  }
  if (route().name === "upload") render(); else toast(activeJob.state === "done" ? `Read ${activeJob.result.tx_count} lines from ${file.name}.` : `Could not read ${file.name}.`);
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
  if (!session) { S.profile = null; renderAuth(); return; }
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
