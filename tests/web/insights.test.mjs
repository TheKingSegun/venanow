import { test } from "node:test";
import assert from "node:assert/strict";
import { pace, healthScore, subscriptions, payee } from "../../web/insights.js";

const env = {
  groceries: { slug: "groceries", grp: "needs" }, food_delivery: { slug: "food_delivery", grp: "wants" },
  rent: { slug: "rent", grp: "needs" }, salary: { slug: "salary", grp: "income" }, savings: { slug: "savings", grp: "savings" },
  loan_repayment: { slug: "loan_repayment", grp: "debt" }, subscriptions: { slug: "subscriptions", grp: "wants" },
};
const t = (d, envelope, amount, tx_type = "debit", extra = {}) => ({ tx_date: d, envelope, amount, tx_type, ...extra });
const budgets = [{ envelope: "groceries", monthly_amount: 100000, effective_from: "2026-01-01" }];

test("pace projects the rest of the month from everyday spending, not from the balance", () => {
  const tx = [t("2026-12-01", "groceries", 10000), t("2026-12-10", "groceries", 20000), t("2026-12-10", "rent", 500000)];
  const p = pace(tx, env, budgets, "2026-12", [], ["2026-12"]);
  assert.equal(p.covered, 10);
  assert.equal(p.complete, false);
  // 30,000 everyday over 10 days = 3,000 a day for 21 more days; rent counted once
  assert.equal(Math.round(p.projected), 530000 + 63000);
});

test("pace adds repeat payments that landed later last month", () => {
  const tx = [t("2026-11-20", "subscriptions", 4400, "debit", { is_recurring: true, recurring_group: "Netflix" }),
    t("2026-12-05", "groceries", 5000)];
  const p = pace(tx, env, budgets, "2026-12", [], ["2026-11", "2026-12"]);
  assert.equal(p.upcoming, 4400);
});

test("a finished month projects exactly what was spent", () => {
  const tx = [t("2026-11-02", "groceries", 40000), t("2026-11-29", "groceries", 1000)];
  const p = pace(tx, env, budgets, "2026-11", [], ["2026-11", "2026-12"]);
  assert.equal(p.complete, true);
  assert.equal(p.projected, 41000);
});

test("spending more than income never scores a good saving rate", () => {
  const tx = [t("2026-12-25", "salary", 100000, "credit"), t("2026-12-02", "groceries", 150000, "debit", { balance: -50000 })];
  const h = healthScore(tx, env, budgets, ["2026-12"]);
  assert.equal(h.parts.find((p) => p.key === "save").pts, 0);
  assert.ok(h.score < 40);
});

test("payee names are readable", () => {
  assert.equal(payee("FIP:MB:CTI/FAIRMONEY MFB/LOAN REPAY"), "Fairmoney Mfb");
  assert.equal(payee("POS TRAN-SHOPRITE LEKKI MALL LAGOS"), "Shoprite Lekki Mall Lagos");
  assert.equal(payee("WEB PURCHASE NETFLIX.COM AMSTERDAM"), "Netflix.com Amsterdam");
});

test("subscriptions group by payee", () => {
  const tx = [t("2026-11-03", "subscriptions", 4400, "debit", { is_recurring: true, recurring_group: "Netflix", description: "WEB PURCHASE NETFLIX.COM" }),
    t("2026-12-03", "subscriptions", 4400, "debit", { is_recurring: true, recurring_group: "Netflix", description: "WEB PURCHASE NETFLIX.COM" })];
  const s = subscriptions(tx, env);
  assert.equal(s.length, 1); assert.equal(s[0].count, 2);
});
