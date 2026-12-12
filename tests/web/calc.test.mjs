// Run with: node --test tests/web/
import test from "node:test";
import assert from "node:assert/strict";
import {
  budgetFor, monthTotals, trend, flags, guessMatch, similarLines, unescapeRule, monthlyRent,
  shortMoney, money, needsReview, planSkip, hasSuggestion, learnedChanges,
} from "../../web/calc.js";

const env = Object.fromEntries([
  ["rent", "needs", "save"], ["groceries", "needs", "spend"], ["transport", "needs", "spend"],
  ["food_delivery", "wants", "spend"], ["fun", "wants", "spend"], ["loan_repayment", "debt", "spend"],
  ["savings", "savings", "save"], ["own_transfer_out", "transfer", "none"], ["work_travel", "work", "none"],
  ["salary", "income", "income"], ["refund", "income", "income"],
].map(([slug, grp, kind]) => [slug, { slug, name: slug.replace("_", " "), grp, kind }]));

let n = 0;
const line = (d, envelope, amount, tx_type = "debit", extra = {}) => ({ id: "t" + ++n, tx_date: d, envelope, amount, tx_type, ...extra });

const tx = [
  line("2026-09-02", "salary", 930000, "credit"),
  line("2026-09-03", "groceries", 60000),
  line("2026-09-05", "food_delivery", 30000),
  line("2026-09-09", "own_transfer_out", 200000),
  line("2026-09-10", "savings", 100000),
  line("2026-10-01", "salary", 930000, "credit"),
  line("2026-10-02", "groceries", 90000),
  line("2026-10-04", "food_delivery", 95000, "debit", { raw_description: "GLOVO LAGOS 0001", envelope_confidence: 0.4 }),
  line("2026-10-05", "loan_repayment", 150995),
  line("2026-10-06", "work_travel", 40000),
  line("2026-10-07", "fun", 12000, "debit", { balance: 8000 }),
];
const budgets = [
  { envelope: "groceries", monthly_amount: 80000, effective_from: "2000-01-01" },
  { envelope: "groceries", monthly_amount: 100000, effective_from: "2026-10-01" },
  { envelope: "food_delivery", monthly_amount: 40000, effective_from: "2000-01-01" },
  { envelope: "rent", monthly_amount: 166666.67, effective_from: "2000-01-01" },
];

test("budget in force is the latest one on or before the month", () => {
  assert.equal(budgetFor(budgets, "groceries", "2026-09"), 80000);
  assert.equal(budgetFor(budgets, "groceries", "2026-10"), 100000);
  assert.equal(budgetFor(budgets, "fun", "2026-10"), 0);
});

test("month totals count needs, wants and debt only", () => {
  const m = monthTotals(tx, env, budgets, "2026-10");
  assert.equal(m.spent, 90000 + 95000 + 150995 + 12000);
  assert.equal(m.byGroup.debt, 150995);
  assert.equal(m.salary, 930000);
  assert.equal(m.claimable, 40000);
  assert.equal(Math.round(m.plan), Math.round(100000 + 40000 + 166666.67));
});

test("rent paid from savings is left out of the plan", () => {
  const skip = planSkip({ rent_paid_from: "savings" });
  assert.deepEqual(skip, ["rent"]);
  assert.equal(monthTotals(tx, env, budgets, "2026-10", skip).plan, 140000);
});

test("trend lines up per month", () => {
  const t = trend(tx, env, budgets, ["2026-09", "2026-10"]);
  assert.deepEqual(t.total, [90000, 347995]);
  assert.deepEqual(t.groups.wants, [30000, 107000]);
  assert.deepEqual(t.envelope("groceries"), [60000, 90000]);
});

test("flags catch overspend, spikes, the floor, review and rent", () => {
  const out = flags({ tx, env, budgets, month: "2026-10", months: ["2026-09", "2026-10"],
    settings: { base_salary: 300000, balance_floor: 10000, rent_paid_from: "savings", rent_amount: 2000000,
                rent_frequency: "yearly", rent_next_due: "2027-03-01" },
    goals: [{ goal_type: "rent_pot", current_amount: 1000000 }], uploads: [] });
  const titles = out.map((f) => f.title).join(" | ");
  assert.match(titles, /over your monthly plan/);
  assert.match(titles, /higher than your regular pay/);
  assert.match(titles, /food delivery: .* over target/);
  assert.match(titles, /jumped this month/);
  assert.match(titles, /Balance fell to/);
  assert.match(titles, /need[s]? a category check/);
  assert.match(titles, /Rent pot is .* short/);
  const rent = out.find((f) => /Rent pot/.test(f.title));
  assert.match(rent.body, /5 months/);
});

test("a quiet month says so", () => {
  const out = flags({ tx: tx.slice(0, 2), env, budgets, month: "2026-09", months: ["2026-09"], settings: {} });
  assert.equal(out[0].level, "good");
});

test("match text prefers the merchant, else name-like words", () => {
  assert.equal(guessMatch({ merchant: "Shoprite", raw_description: "POS SHOPRITE LEKKI" }), "Shoprite");
  assert.equal(guessMatch({ raw_description: "NIP TRF FRM 000123456 CHIDI OKAFOR TO ADEYEMI" }), "CHIDI OKAFOR");
  // the guess must appear in the narration as written, and bank names are not names
  assert.equal(guessMatch({ raw_description: "NIP TRF TO CHIDI OKAFOR/KUDA/553321" }), "CHIDI OKAFOR");
  assert.equal(guessMatch({ raw_description: "WEB PURCHASE GLOVOAPP LAGOS NG", merchant: "Glovo" }), "Glovo");
  assert.equal(guessMatch({ raw_description: "POS PURCHASE BODYLINE GYM IKOYI", merchant: "Bodyline Fitness" }), "BODYLINE GYM IKOYI");
  assert.equal(guessMatch({ raw_description: "POS PURCHASE GLOVO LAGOS NG 4421" }), "GLOVO");
});

test("similar lines match text and direction and skip manual ones", () => {
  const t = { id: "x", tx_type: "debit", raw_description: "GLOVO A" };
  const pool = [t, { id: "a", tx_type: "debit", raw_description: "glovo b" },
    { id: "b", tx_type: "credit", raw_description: "GLOVO refund" },
    { id: "c", tx_type: "debit", raw_description: "GLOVO c", envelope_source: "manual" }];
  assert.deepEqual(similarLines(pool, t, "Glovo").map((x) => x.id), ["x", "a"]);
  assert.deepEqual(similarLines(pool, t, "gl"), []);
});

test("small helpers", () => {
  assert.equal(unescapeRule("CHIDI\\ OKAFOR\\.NG"), "CHIDI OKAFOR.NG");
  assert.equal(Math.round(monthlyRent(2000000, "yearly")), 166667);
  assert.equal(monthlyRent(900000, "quarterly"), 300000);
  assert.equal(monthlyRent(1, "none"), 0);
  assert.equal(shortMoney(1234567), "₦1.23m");
  assert.equal(shortMoney(450000), "₦450k");
  assert.equal(shortMoney(12500), "₦12.5k");
  assert.equal(money(930000), "₦930,000");
  assert.equal(needsReview({ envelope_confidence: 0.4 }), true);
  assert.equal(needsReview({ envelope_confidence: 0.4, reviewed_at: "x" }), false);
  assert.equal(needsReview({ envelope_confidence: 0.4, envelope_source: "manual" }), false);
});

test("learned suggestions put a line in review only when they disagree", () => {
  const base = { reviewed_at: null, envelope_source: "rule", envelope_confidence: 0.95, envelope: "food_delivery" };
  assert.equal(needsReview(base), false);
  assert.equal(needsReview({ ...base, learned_envelope: "groceries", learned_confidence: 0.5 }), true);
  assert.equal(needsReview({ ...base, learned_envelope: "groceries", learned_confidence: 0.2 }), false);
  assert.equal(needsReview({ ...base, learned_envelope: "food_delivery", learned_confidence: 0.9 }), false);
  assert.equal(needsReview({ ...base, envelope_source: "manual", learned_envelope: "groceries", learned_confidence: 0.9 }), false);
  assert.equal(hasSuggestion({ ...base, learned_envelope: "groceries", learned_confidence: 0.3 }), true);
  // a learned line the learner is sure about leaves the queue
  assert.equal(needsReview({ ...base, envelope: "transport", envelope_source: "learned", envelope_confidence: 0.75, learned_envelope: "transport", learned_confidence: 0.75 }), false);
});

test("learnedChanges counts what the learner did, not what the person did", () => {
  const before = new Map([
    ["a", ["transport", "amount", true]], ["b", ["transport", "amount", true]],
    ["c", ["family_support", "learned", false]], ["d", ["one_offs", "amount", true]], ["e", ["eating_out", "rule", true]],
  ]);
  const after = [
    { id: "a", envelope: "family_support", envelope_source: "manual", reviewed_at: "x" },              // the person's own change
    { id: "b", envelope: "family_support", envelope_source: "learned", envelope_confidence: 0.75 },    // moved by learning
    { id: "c", envelope: "transport", envelope_source: "amount", envelope_confidence: 0.55 },          // back to its guess
    { id: "d", envelope: "one_offs", envelope_source: "amount", envelope_confidence: 0.5 },            // untouched, still in review
    { id: "e", envelope: "eating_out", envelope_source: "learned", envelope_confidence: 0.75 },        // same category, now sure
  ];
  assert.deepEqual(learnedChanges(before, after, ["a"]), { moved: 2, cleared: 1 });
});
