// Parity tests: the browser reader must give the same lines, fingerprints, categories and
// envelopes as the Python pipeline on the same files (reference dumped by scripts/dump_reference.py).
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { readStatement } from "../../web/reader/pipeline.js";
import { parseDate, parseNaira } from "../../web/reader/naira.js";

const here = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(here, "../..");
const ref = JSON.parse(await readFile(path.join(here, "fixtures/python_reference.json"), "utf8"));

let pdfjs = null;
try {
  const require = createRequire(import.meta.url);
  const p = process.env.PDFJS_PATH || require.resolve("pdfjs-dist/legacy/build/pdf.mjs", { paths: [root, "/home/claude/vend"] });
  pdfjs = await import(p);
} catch { /* PDF tests skip without pdfjs-dist */ }
const libs = { pdf: (buf) => pdfjs.getDocument({ data: new Uint8Array(buf), disableFontFace: true, useSystemFonts: false }).promise };

async function fileOf(rel) {
  const p = path.join(root, rel);
  return new File([await readFile(p)], path.basename(p));
}
const HOLDER = { settings: { holder_name: "ADEYEMI KOLAWOLE BANJO", surname: "ADEYEMI" } };

function compare(name, got) {
  const want = ref[name].rows;
  const byLine = [...got.transactions].sort((a, b) => a.line_no - b.line_no);
  assert.equal(byLine.length, want.length, `${name}: line count`);
  const fields = ["tx_date", "amount", "tx_type", "balance", "category", "envelope", "envelope_source", "is_recurring", "recurring_group", "description", "channel"];
  const diffs = [];
  // pdfplumber keeps a newline inside wrapped cells, and the Python merchant regex stops at it,
  // so merchant names are compared only for lines that did not wrap
  byLine.forEach((g, i) => { if (!want[i].raw_desc.includes("\n") && g.merchant !== want[i].merchant) diffs.push(`${i} merchant: js=${g.merchant} py=${want[i].merchant}`); });
  byLine.forEach((g, i) => { for (const f of fields) if (JSON.stringify(g[f] ?? null) !== JSON.stringify(want[i][f] ?? null)) diffs.push(`${i} ${f}: js=${JSON.stringify(g[f])} py=${JSON.stringify(want[i][f])}`); });
  assert.deepEqual(diffs.slice(0, 15), [], `${name}: field differences`);
  return byLine;
}

test("dates are read day first", () => {
  assert.equal(parseDate("01/02/2026"), "2026-02-01");
  assert.equal(parseDate("02-Oct-2026"), "2026-10-02");
  assert.equal(parseDate("2026-03-15 10:22:01"), "2026-03-15");
  assert.equal(parseDate("13/01/2026"), "2026-01-13");
  assert.equal(parseNaira("₦1,234.50 DR"), 1234.5);
  assert.equal(parseNaira("(4,392.89)"), 0);
});

test("GTBank CSV matches the Python pipeline", async () => {
  const got = await readStatement(await fileOf("sample_data/sample_statement_gtbank.csv"), libs);
  const rows = compare("sample_statement_gtbank.csv", got);
  // dates: the Python reader matched the GTBank profile (day first) too
  assert.ok(rows.every((r) => r.fingerprint.length === 64));
});

test("First Bank CSV matches, fingerprints included", async () => {
  const got = await readStatement(await fileOf("sample_data/sample_statement_firstbank.csv"), libs, HOLDER);
  const rows = compare("sample_statement_firstbank.csv", got);
  assert.deepEqual(rows.map((r) => r.fingerprint), ref["sample_statement_firstbank.csv"].rows.map((r) => r.fingerprint));
});

for (const pdf of ["firstbank_top.pdf", "firstbank_middle.pdf"]) {
  test(`First Bank PDF (${pdf}) reconciles and matches`, { skip: !pdfjs && "pdfjs-dist not installed" }, async () => {
    const got = await readStatement(await fileOf("tests/web/fixtures/" + pdf), libs, HOLDER);
    assert.equal(got.reconciliation.matches, true, JSON.stringify(got.reconciliation));
    assert.equal(got.statement_meta.account_number, "3100000000");
    const rows = compare(pdf, got);
    const want = ref[pdf].rows;
    // narrations match apart from how wrapped lines are joined (pdfplumber keeps a newline)
    rows.forEach((r, i) => assert.equal(r.raw_desc, want[i].raw_desc.split(/\s+/).join(" ")));
  });
}
