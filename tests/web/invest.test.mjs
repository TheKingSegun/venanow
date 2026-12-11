// Run with: node --test tests/web/
import test from "node:test";
import assert from "node:assert/strict";
import {
  holdingAt, portfolioAt, statementContributions, cashAt, netWorthSeries, savingPattern,
  project, rentOutflows, blendedReturn, DEFAULT_ASSUMPTIONS, addMonths, monthEnd,
} from "../../web/invest.js";

const near = (a, b, tol = 1) => assert.ok(Math.abs(a - b) <= tol, `${a} not within ${tol} of ${b}`);

test("month helpers", () => {
  assert.equal(addMonths("2026-11", 2), "2027-01");
  assert.equal(monthEnd("2026-02"), "2026-02-28");
});

test("NGX shares: units times the latest price, gain against cost", () => {
  const h = { id: "h1", kind: "ngx", symbol: "GTCO" };
  const e = [{ holding_id: "h1", entry_date: "2026-06-01", kind: "contribution", amount: 500000, units: 5000, currency: "NGN" }];
  const market = { quotes: [{ symbol: "GTCO", quote_date: "2026-06-01", price: 100 }, { symbol: "GTCO", quote_date: "2026-12-10", price: 110.1 }] };
  const r = holdingAt(h, e, "2026-12-10", market);
  near(r.value, 550500); near(r.invested, 500000); near(r.gainPct * 100, 10.1, 0.01);
  assert.equal(r.priceDate, "2026-12-10");
  // before any quote: falls back to cost and says it is an estimate
  const r0 = holdingAt(h, e, "2026-06-01", { quotes: [] });
  near(r0.value, 500000); assert.equal(r0.estimated, true);
  assert.equal(holdingAt(h, e, "2026-05-01", market), null);
});

test("dollar asset: stated USD value times today's rate; money in at the rate of its day", () => {
  const h = { id: "h2", kind: "usd" };
  const e = [
    { holding_id: "h2", entry_date: "2026-05-02", kind: "contribution", amount: 1000, currency: "USD", fx_rate: 1500 },
    { holding_id: "h2", entry_date: "2026-11-30", kind: "value", amount: 1080, currency: "USD" },
  ];
  const r = holdingAt(h, e, "2026-12-10", { fx: [{ rate_date: "2026-12-10", rate: 1374.6 }] });
  near(r.value, 1080 * 1374.6); near(r.invested, 1500000);
  // dollars up 8% but the naira strengthened, so the naira gain is negative
  assert.ok(r.gain < 0);
});

test("fixed income: simple interest stops at maturity", () => {
  const h = { id: "h3", kind: "fixed", rate_pct: 18, maturity_date: "2026-12-31" };
  const e = [{ holding_id: "h3", entry_date: "2026-01-01", kind: "contribution", amount: 1000000, currency: "NGN" }];
  near(holdingAt(h, e, "2027-06-30", {}).value, 1000000 * (1 + 0.18 * 364 / 365));
});

test("savings: last balance grows daily, later deposits added", () => {
  const h = { id: "h4", kind: "savings", rate_pct: 16 };
  const e = [{ holding_id: "h4", entry_date: "2026-11-01", kind: "value", amount: 1000000 },
             { holding_id: "h4", entry_date: "2026-11-15", kind: "contribution", amount: 100000, currency: "NGN" }];
  const r = holdingAt(h, e, "2026-12-01", {});
  near(r.value, 1000000 * Math.pow(1 + 0.16 / 365, 30) + 100000 * Math.pow(1 + 0.16 / 365, 16), 2);
  assert.equal(r.estimated, true);
});

test("an opening balance counts as money put in, not profit", () => {
  const h = { id: "h6", kind: "savings", rate_pct: 0 };
  const e = [{ holding_id: "h6", entry_date: "2026-04-30", kind: "value", amount: 600000, currency: "NGN" },
             { holding_id: "h6", entry_date: "2026-05-02", kind: "contribution", amount: 150000, currency: "NGN" }];
  const r = holdingAt(h, e, "2026-06-01", {});
  assert.equal(r.invested, 750000); assert.equal(r.value, 750000); assert.equal(r.gain, 0);
});

test("statement lines become contributions by match text", () => {
  const tx = [{ id: "a", tx_date: "2026-10-02", tx_type: "debit", amount: 150000, raw_description: "NIP TRF TO COWRYWISE/SAVINGS" },
              { id: "b", tx_date: "2026-10-03", tx_type: "debit", amount: 5000, raw_description: "MTN DATA" }];
  const c = statementContributions({ id: "h", match_text: "cowrywise" }, tx);
  assert.equal(c.length, 1); assert.equal(c[0].kind, "contribution"); assert.equal(c[0].amount, 150000);
  assert.deepEqual(statementContributions({ id: "h", match_text: "co" }, tx), []);
});

test("cash is the last balance of each account in the month", () => {
  const tx = [
    { account_id: "A", tx_date: "2026-10-30", statement_line: 1, balance: 500 },
    { account_id: "A", tx_date: "2026-10-30", statement_line: 2, balance: 450 },
    { account_id: "B", tx_date: "2026-10-12", statement_line: 1, balance: 100 },
    { account_id: "A", tx_date: "2026-11-02", statement_line: 3, balance: 9999 },
  ];
  assert.equal(cashAt(tx, "2026-10"), 550);
  assert.equal(cashAt(tx, "2026-09"), null);
});

const env = { salary: { grp: "income" }, food: { grp: "wants" }, rent: { grp: "needs" }, savings: { grp: "savings" } };
const mk = (m, inc, spend, save) => [
  { tx_date: m + "-01", tx_type: "credit", envelope: "salary", amount: inc },
  { tx_date: m + "-05", tx_type: "debit", envelope: "food", amount: spend },
  { tx_date: m + "-06", tx_type: "debit", envelope: "savings", amount: save },
];

test("saving pattern uses the median so a bonus month does not dominate", () => {
  const months = ["2026-05", "2026-06", "2026-07", "2026-08", "2026-09", "2026-10"];
  const tx = months.flatMap((m, i) => mk(m, i === 5 ? 1665701 : 930000, 600000, 150000));
  const p = savingPattern(tx, env, months);
  assert.equal(p.saving, 330000); assert.equal(p.invested, 150000);
  near(p.investShare, 150000 / 330000, 0.001);
});

test("projection: base sits between low and high, rent comes out, today's money is lower", () => {
  const a = { ...DEFAULT_ASSUMPTIONS };
  const pattern = { saving: 300000, investShare: 0.5 };
  const rent = rentOutflows({ rent_frequency: "yearly", rent_paid_from: "savings", rent_amount: 2000000, rent_next_due: "2027-03-01" }, "2026-12", 24);
  assert.deepEqual(rent.map((r) => r.month), ["2027-03", "2028-03"]);
  const p = project({ month: "2026-12", cash: 500000, invest: 3000000 }, pattern, a, 24, rent, 16);
  assert.equal(p.length, 24);
  for (const r of p) { assert.ok(r.low <= r.base && r.base <= r.high); assert.ok(r.baseReal < r.base); }
  // the March rent month drops against February
  const feb = p.find((r) => r.month === "2027-02"), mar = p.find((r) => r.month === "2027-03");
  assert.ok(mar.base < feb.base);
  // without rent the same plan ends higher by at least the two payments
  const free = project({ month: "2026-12", cash: 500000, invest: 3000000 }, pattern, a, 24, [], 16);
  assert.ok(free[23].base - p[23].base >= 4000000);
});

test("blended return weights by value and turns dollar returns into naira", () => {
  const a = DEFAULT_ASSUMPTIONS;
  const rows = [{ h: { kind: "usd" }, value: 100 }, { h: { kind: "savings", rate_pct: 16 }, value: 100 }];
  near(blendedReturn(rows, a), (((1.07 * 1.08) - 1) * 100 + 16) / 2, 0.01);
});

test("portfolio and net worth add up", () => {
  const holdings = [{ id: "h4", kind: "savings", rate_pct: 0 }];
  const entries = [{ holding_id: "h4", entry_date: "2026-10-01", kind: "value", amount: 1000 }];
  const p = portfolioAt(holdings, entries, "2026-10-31", {});
  assert.equal(p.value, 1000);
  const nw = netWorthSeries(["2026-10"], [{ account_id: "A", tx_date: "2026-10-30", balance: 200 }], holdings, entries, {});
  assert.equal(nw[0].total, 1200);
});
