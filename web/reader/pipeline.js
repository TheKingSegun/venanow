// reader/pipeline.js: read a statement file in the browser, the same stages as pipeline/processor.py.
//   1. read (CSV, Excel, PDF text, or OCR for scans and photos)
//   2. standardise and clean   3. classify   4. recurring   5. envelopes   6. check against printed totals
// Nothing leaves the device until the person saves the result.

import { tableFromCsv, mapTable, standardize, metaFromText, metaFromCsv, tablesFromPages, toLines, lineText,
  parseStatementLines, chainRatio, totals, reconciles } from "./ingest.js";
import { classify } from "./classify.js";
import { detectRecurring } from "./recurring.js";
import { ENVELOPES, assignEnvelope, holder as makeHolder, rulesFromRows, SMALL_TRANSFER_LIMIT } from "./envelopes.js";

export const MIN_TEXT_CHARS_PER_PAGE = 80;
export const IMAGE_EXT = ["jpg", "jpeg", "png", "webp", "heic"];

/** Positioned text items per page from a pdf.js document. y runs top to bottom. */
export async function pdfPages(doc) {
  const pages = [];
  for (let n = 1; n <= doc.numPages; n++) {
    const page = await doc.getPage(n);
    const vp = page.getViewport({ scale: 1 });
    const tc = await page.getTextContent();
    pages.push(tc.items.filter((i) => typeof i.str === "string").map((i) => ({
      str: i.str, x: i.transform[4], y: vp.height - i.transform[5], w: i.width, h: Math.hypot(i.transform[2], i.transform[3]) || i.height || 8,
    })));
  }
  return pages;
}

function pickBest(cands, meta) {
  const scored = cands.filter((c) => c.rows.length).map((c) => ({ ...c, rec: reconciles(c.rows, meta), chain: chainRatio(c.rows) ?? 0 }));
  scored.sort((a, b) => (Number(b.rec === true) - Number(a.rec === true)) || (b.chain - a.chain) || (b.rows.length - a.rows.length));
  return scored[0] || null;
}

/**
 * Read raw rows from a file. `libs` supplies loaders so the same code runs in Node tests:
 *   libs.pdf(arrayBuffer) -> pdf.js document, libs.xlsx(arrayBuffer) -> CSV text of the first sheet,
 *   libs.ocr(fileOrPages, onProgress) -> lines of text
 */
export async function readRows(file, libs, onProgress = () => {}) {
  const name = file.name || "statement";
  const ext = (name.split(".").pop() || "").toLowerCase();
  const buf = await file.arrayBuffer();
  if (ext === "csv" || file.type === "text/csv") {
    const text = new TextDecoder("utf-8").decode(buf);
    onProgress("Reading the lines");
    return { rows: mapTable(tableFromCsv(text)), meta: metaFromCsv(text), method: "csv" };
  }
  if (ext === "xls" || ext === "xlsx") {
    onProgress("Opening the spreadsheet");
    const text = await libs.xlsx(buf);
    return { rows: mapTable(tableFromCsv(text)), meta: metaFromCsv(text), method: "excel" };
  }
  if (ext === "pdf" || file.type === "application/pdf") {
    onProgress("Opening the PDF");
    let doc;
    try { doc = await libs.pdf(buf); }
    catch (e) {
      if (/password/i.test(e?.name || e?.message || "")) throw new Error("This PDF is locked with a password. Open it, save a copy without the password, then add that copy.");
      throw new Error("This PDF could not be opened. Download it again from your bank and retry.");
    }
    const pages = await pdfPages(doc);
    const chars = pages.slice(0, 3).map((p) => p.map((i) => i.str).join("").trim().length);
    if (!chars.length || Math.max(...chars) < MIN_TEXT_CHARS_PER_PAGE) {
      onProgress("This PDF is a scan. Reading it with OCR, which takes a minute");
      return scanResult(await libs.ocr({ pdf: doc }, onProgress));
    }
    const pageLines = pages.map((p) => toLines(p).map(lineText));
    const first = pageLines[0].join("\n");
    const lastWithClosing = [...pageLines].reverse().find((ls) => ls.join(" ").toLowerCase().includes("closing balance")) || pageLines[pageLines.length - 1];
    const meta = metaFromText(first + "\n" + lastWithClosing.join("\n"));
    onProgress("Reading the lines");
    const cands = [];
    const table = tablesFromPages(pages);
    if (table && table.records.length) { try { cands.push({ rows: mapTable(table), method: "text" }); } catch { /* fall through */ } }
    cands.push({ rows: parseStatementLines(pageLines.flat()).rows, method: "text-lines" });
    const best = pickBest(cands, meta);
    if (!best) throw new Error("No transactions found in this PDF. If your bank lets you, export the statement as CSV and add that instead.");
    return { rows: best.rows, meta, method: "text" };
  }
  if (IMAGE_EXT.includes(ext) || /^image\//.test(file.type)) {
    onProgress("Reading the photo. This takes up to a minute on a phone");
    return scanResult(await libs.ocr({ image: file }, onProgress));
  }
  throw new Error("Add a PDF, CSV or Excel statement, or a photo (JPG, PNG, WebP).");
}

function scanResult(lines) {
  const text = lines.join("\n");
  const parsed = parseStatementLines(lines);
  if (!parsed.rows.length) throw new Error("Could not read any transactions from this scan. Try a sharper photo in good light, or the bank's PDF.");
  return { rows: parsed.rows, meta: metaFromText(text), method: "tesseract", quality: parsed.quality };
}

/**
 * The whole pipeline. `ctx` carries the person's settings, rules and custom category groups:
 *   { settings: {holder_name, surname, small_transfer_limit}, rules: envelope_rules rows, groups: {slug: grp} }
 */
export async function readStatement(file, libs, ctx = {}, onProgress = () => {}) {
  const t0 = performance.now();
  const read = await readRows(file, libs, onProgress);
  const warnings = [];
  onProgress("Sorting every line");
  const rows = await standardize(read.rows);
  if (!rows.length) throw new Error("No transactions were left after reading. Check that this is a standard bank statement.");
  for (const r of rows) { const [c, conf] = classify(r.description, r.tx_type); r.category = c; r.confidence = conf; r.classified_by = "rule"; }
  rows.sort((a, b) => (a.tx_date < b.tx_date ? 1 : a.tx_date > b.tx_date ? -1 : b.amount - a.amount));
  detectRecurring(rows);

  const st = ctx.settings || {};
  let h = null;
  if (st.holder_name) h = makeHolder(st.holder_name, st.surname);
  else if (read.meta.account_name) h = makeHolder(read.meta.account_name, read.meta.account_name.split(/\s+/)[0]);
  const rules = rulesFromRows(ctx.rules || []);
  const small = st.small_transfer_limit != null ? Number(st.small_transfer_limit) : SMALL_TRANSFER_LIMIT;
  const groups = ctx.groups || {};
  for (const r of rows) {
    const [env, src, conf] = assignEnvelope(r.raw_desc.split(/\s+/).filter(Boolean).join(" "), r.tx_type, r.amount, r.category, h, rules, small);
    r.envelope = env; r.envelope_source = src; r.envelope_confidence = conf;
    r.envelope_group = ENVELOPES[env] ? ENVELOPES[env][1] : groups[env] || "wants";
  }

  const t = totals(rows);
  const meta = { ...read.meta, scan_method: read.method === "tesseract" ? "tesseract" : "text" };
  const recon = { parsed_debit: t.debit, parsed_credit: t.credit, stated_debit: meta.total_debit, stated_credit: meta.total_credit,
    matches: reconciles(rows, meta) };
  if (recon.matches === false) warnings.push("The lines do not add up to the totals printed on the statement. Some lines may be missing or misread.");
  if (read.method === "tesseract") warnings.push("Read from a photo or scan. Check a few amounts against the paper before relying on them.");

  const bankCount = {};
  for (const r of rows) if (r.bank) bankCount[r.bank] = (bankCount[r.bank] || 0) + 1;
  const bank = Object.entries(bankCount).sort((a, b) => b[1] - a[1])[0]?.[0] || null;
  const dates = rows.map((r) => r.tx_date).sort();
  return { transactions: rows, bank_detected: bank, period_start: dates[0], period_end: dates[dates.length - 1], tx_count: rows.length,
    statement_meta: meta, reconciliation: recon, warnings, method: read.method, quality: read.quality || null,
    needs_review: rows.filter((r) => r.envelope_confidence < 0.6).length, ms: Math.round(performance.now() - t0) };
}
