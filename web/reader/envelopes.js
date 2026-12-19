// reader/envelopes.js: budget envelopes, ported from pipeline/envelopes.py.
// Order: personal rules, account holder, built-in merchant rules, amount rules, category fallback.

export const ENVELOPES = {
  rent: ["Rent", "needs", "save"], groceries: ["Groceries", "needs", "spend"], eating_out: ["Eating out", "needs", "spend"],
  family_support: ["Family support", "needs", "spend"], transport: ["Transport and vendors", "needs", "spend"],
  data_airtime: ["Data and airtime", "needs", "spend"], utilities: ["Utilities", "needs", "spend"],
  bank_fees: ["Bank fees", "needs", "spend"], giving: ["Giving", "needs", "spend"],
  food_delivery: ["Food delivery", "wants", "spend"], transfers_people: ["Random transfers", "wants", "spend"],
  subscriptions: ["Subscriptions", "wants", "spend"], app_store: ["App store purchases", "wants", "spend"],
  fun: ["Fun: gym, shopping, events", "wants", "spend"], one_offs: ["Random one-offs", "wants", "spend"],
  trading: ["Trading / prop firm", "wants", "spend"], loan_repayment: ["Loan repayment", "debt", "spend"],
  savings: ["Savings and investments", "savings", "save"], own_transfer_out: ["To own account", "transfer", "none"],
  own_transfer_in: ["From own account", "transfer", "none"], work_travel: ["Work travel (claimable)", "work", "none"],
  pass_through: ["Pass-through", "pass_through", "none"], salary: ["Salary", "income", "income"],
  reimbursement: ["Employer reimbursement", "income", "income"], refund: ["Refund", "income", "income"],
  other_income: ["Gifts and repayments", "income", "income"],
};

/** A rule: envelope, regex patterns, optional direction and amount band [min, max). */
export function makeRule(envelope, patterns, { tx_type = null, min = null, max = null, confidence = 0.95 } = {}) {
  return { envelope, tx_type, min, max, confidence, re: patterns.map((p) => new RegExp(p, "i")) };
}
function matches(rule, desc, txType, amount) {
  if (rule.tx_type && rule.tx_type !== txType) return false;
  if (rule.min != null && amount < rule.min) return false;
  if (rule.max != null && amount >= rule.max) return false;
  return rule.re.some((r) => r.test(desc));
}

const R = String.raw;
const D = { tx_type: "debit" };
export const BUILTIN_RULES = [
  makeRule("reimbursement", ["concur", "reimb", "allowance", R`per\s*diem`], { tx_type: "credit" }),
  makeRule("salary", ["salary", "payroll", "^neft from", R`\bneft\b`], { tx_type: "credit" }),
  makeRule("refund", ["refund", "reversal", R`cpwinward.*glo\s*voapp`], { tx_type: "credit" }),
  makeRule("bank_fees", [R`charges?\b`, "stamp duty", "sms alert", "mntce", "maintenance fee", "^vat on", R`\blevy\b`, "commission",
    R`\btxns\s+frm\b`, R`ref\d+\s+t\w*sactions?\(s\)`], D),
  makeRule("savings", ["fbnmm", "money market", "mutual fund", "cowrywise", "piggyvest", "risevest", "bamboo", "chaka", "trove",
    "treasury bill", "t-bill", R`\bfd\b.*invst`, "fixed deposit", R`stanbic\s*ibtc\s*asset`, R`arm\s*investment`, "meristem"], D),
  makeRule("trading", ["the[5s]ers", "ftmo", "fundednext", R`funded\s*trader`, R`prop\s*firm`, R`trade\s*the\s*pool`, "myforexfunds",
    "deriv", "exness", "hfmarkets", "hotforex", "binance", "bybit", "octafx"], D),
  makeRule("loan_repayment", ["fairmoney", R`carbon\s*loan`, "palmcredit", "renmoney", R`branch\s*int`, "lcredit", "okash", "easemoni",
    R`loan\s*repay`], D),
  makeRule("food_delivery", ["glovo", "chowdeck", R`jumia\s*food`, "heyfood", "foodcourt", R`bolt\s*food`, "chops"], D),
  makeRule("groceries", ["supermarket", "shoprite", R`\bspar\b`, "ebeano", R`prince\s*ebeano`, "justrite", R`market\s*square`, "grocer",
    "hubmart", "addide"], D),
  makeRule("eating_out", [R`food\s*concepts`, R`chicken\s*republic`, R`\bkfc\b`, "domino", "bistro", "restaurant", R`\bcafe\b`, "creamery",
    R`cold\s*stone`, "barcelos", "tastee", R`sweet\s*sensation`, R`mr\s*biggs`, "kilimanjaro", R`cafe\s*neo`, "lounge", "suya"], D),
  makeRule("eating_out", ["hotel"], { tx_type: "debit", max: 20000, confidence: 0.70 }),
  makeRule("work_travel", ["aviation", R`air\s*peace`, "arik", R`ibom\s*air`, R`united\s*nigeria`, R`overland\s*airways`, "flight",
    "airline", "hotel"], { tx_type: "debit", min: 20000, confidence: 0.80 }),
  makeRule("app_store", [R`google\s*play`, "googleplay", R`app\s*store`], D),
  makeRule("subscriptions", ["anthropic", "claude", "openai", "chatgpt", R`apple\.com`, "netflix", "spotify", "youtube", "dstv", "gotv",
    "showmax", "canva", "notion", "microsoft", "icloud", "github"], D),
  makeRule("data_airtime", ["airtime", R`data\s*(bundle|sub|purch)`, R`\bmtnn?\b`, "airtel", R`\bglo\b`, "9mobile"], D),
  makeRule("utilities", ["ekedc", "ikedc", "electric", R`prepaid\s*token`, "lawma", "spectranet", R`smile\s*comm`, R`water\s*bill`,
    R`gas\s*refill`], D),
  makeRule("fun", ["fitness", R`\bgym\b`, "cinema", "filmhouse", "genesis", R`events?\b`, "ticket", R`spa\b`, "salon", "barb"], D),
  makeRule("giving", ["church", "tithe", "offering", "mosque", "charity", R`foundation\b`, "ministr"], D),
  makeRule("transport", [R`\buber\b`, R`\bbolt\b(?!\s*food)`, "indrive", "gokada", "rida", R`filling\s*station`, R`total\s*energies`,
    "petrol", R`\bfuel\b`, R`lcc\b`, "toll"], D),
];

const TRANSFER_RE = /^(fip|uip|cip|iip|nip|fbnmobile)[:/]|transfer\s+to|trf\s+to|\bmb:/i;
const CARD_RE = /^pos\s*tran|online\s*payment|web\s*purchase|^t\s+\w|atm\s*withdrawal/i;
export const SMALL_TRANSFER_LIMIT = 10000;

const FALLBACK = {
  food: "eating_out", transport: "transport", rent: "rent", utilities: "utilities", subscriptions: "subscriptions",
  business: "one_offs", transfers: "transfers_people", miscellaneous: "one_offs", income: "other_income",
  freelance: "other_income", investment: "other_income",
};

const words = (s) => String(s).toLowerCase().split(/[^a-z]+/).filter((w) => w.length >= 4);

/** Who owns the statement, for own-account and family transfers. */
export function holder(fullName, surname) {
  const full = String(fullName || "");
  return { full_name: full, surname: String(surname || full.split(/\s+/)[0] || ""), tokens: words(full) };
}
function nameHits(h, desc) {
  const ws = words(desc), sur = h.surname.toLowerCase();
  let hits = 0, surnameHit = false;
  for (const tok of h.tokens) {
    if (ws.some((w) => tok.startsWith(w) || w.startsWith(tok))) { hits++; if (tok === sur) surnameHit = true; }
  }
  return [hits, surnameHit];
}

/** Personal rules from envelope_rules rows. Lower priority runs first; a bad pattern is skipped. */
export function rulesFromRows(rows) {
  const sorted = [...(rows || [])].sort((a, b) => ((a.priority ?? 100) - (b.priority ?? 100)) || String(a.created_at || "").localeCompare(String(b.created_at || "")));
  const out = [];
  for (const r of sorted) {
    if (!ENVELOPES[r.envelope] && !String(r.envelope || "").startsWith("c_")) continue;
    try {
      out.push(makeRule(r.envelope, [toJsRegex(r.pattern)], { tx_type: r.tx_type || null,
        min: r.min_amount != null ? Number(r.min_amount) : null, max: r.max_amount != null ? Number(r.max_amount) : null, confidence: 0.99 }));
    } catch { /* invalid pattern: skip it rather than fail the upload */ }
  }
  return out;
}
// Patterns are stored in PostgreSQL/Python syntax; the inline (?i) flag is not valid in JavaScript
const toJsRegex = (p) => String(p).replace(/^\(\?i\)/, "");

export function assignEnvelope(desc, txType, amount, category = "miscellaneous", h = null, userRules = [], small = SMALL_TRANSFER_LIMIT) {
  desc = desc || "";
  for (const r of userRules || []) if (matches(r, desc, txType, amount)) return [r.envelope, "user", r.confidence];
  if (h && h.full_name) {
    const [hits, sur] = nameHits(h, desc);
    if (hits >= 2) return [txType === "debit" ? "own_transfer_out" : "own_transfer_in", "holder", 0.90];
    if (hits === 1 && sur && txType === "debit") return ["family_support", "holder", 0.75];
  }
  for (const r of BUILTIN_RULES) if (matches(r, desc, txType, amount)) return [r.envelope, "rule", r.confidence];
  if (txType === "debit") {
    if (TRANSFER_RE.test(desc)) return amount < small ? ["transport", "amount", 0.55] : ["transfers_people", "amount", 0.55];
    if (CARD_RE.test(desc)) return ["one_offs", "amount", 0.50];
  }
  if (txType === "credit") return ["other_income", "category", 0.50];
  return [FALLBACK[category] || "one_offs", "category", 0.45];
}
