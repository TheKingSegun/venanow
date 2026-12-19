// reader/browser.js: the libraries the reader needs, loaded only when a file asks for them.
// All are served from VenaNow's own address (web/vendor, filled by vendor.sh).

const base = new URL("../vendor/", import.meta.url).href;

let pdfjs;
async function pdf(buf) {
  if (!pdfjs) {
    pdfjs = await import(base + "pdfjs/pdf.min.mjs");
    pdfjs.GlobalWorkerOptions.workerSrc = base + "pdfjs/pdf.worker.min.mjs";
  }
  return pdfjs.getDocument({ data: new Uint8Array(buf), isEvalSupported: false }).promise;
}

function script(src) {
  return new Promise((ok, fail) => {
    if ([...document.scripts].some((s) => s.src === src)) return ok();
    const s = document.createElement("script");
    s.src = src; s.onload = ok; s.onerror = () => fail(new Error("Could not load the reader. Check your connection."));
    document.head.appendChild(s);
  });
}

async function xlsx(buf) {
  await script(base + "xlsx/xlsx.mini.min.js");
  const wb = window.XLSX.read(new Uint8Array(buf), { type: "array", cellDates: false });
  const ws = wb.Sheets[wb.SheetNames[0]];
  return window.XLSX.utils.sheet_to_csv(ws, { blankrows: false, rawNumbers: false });
}

// Photos are scaled so the long edge is about 3000px (what Tesseract reads best) and greyed.
async function imageCanvas(blob) {
  const bmp = await createImageBitmap(blob, { imageOrientation: "from-image" });
  const scale = Math.min(3, 3000 / Math.max(bmp.width, bmp.height));
  const c = document.createElement("canvas");
  c.width = Math.round(bmp.width * scale); c.height = Math.round(bmp.height * scale);
  const g = c.getContext("2d", { willReadFrequently: true });
  g.filter = "grayscale(1) contrast(1.35)";
  g.drawImage(bmp, 0, 0, c.width, c.height);
  return c;
}
async function pdfPageCanvases(doc) {
  const out = [];
  for (let n = 1; n <= doc.numPages; n++) {
    const page = await doc.getPage(n);
    const vp = page.getViewport({ scale: 300 / 72 });
    const c = document.createElement("canvas");
    c.width = vp.width; c.height = vp.height;
    await page.render({ canvasContext: c.getContext("2d"), viewport: vp }).promise;
    out.push(c);
  }
  return out;
}

// OCR: Tesseract in a worker, English, block-of-text mode as the Python reader used (--psm 6)
async function ocr(src, onProgress = () => {}) {
  await script(base + "tesseract/tesseract.min.js");
  const pages = src.pdf ? await pdfPageCanvases(src.pdf) : [await imageCanvas(src.image)];
  const worker = await window.Tesseract.createWorker("eng", 1, {
    workerPath: base + "tesseract/worker.min.js", corePath: base + "tesseract/", langPath: base + "tesseract/",
    workerBlobURL: false,
    logger: (m) => { if (m.status === "recognizing text") onProgress(`Reading the ${pages.length > 1 ? "pages" : "photo"}: ${Math.round(m.progress * 100)}%`); },
  });
  try {
    await worker.setParameters({ tessedit_pageseg_mode: "6", preserve_interword_spaces: "1" });
    const lines = [];
    for (const c of pages) {
      const { data } = await worker.recognize(c);
      for (const l of data.lines || []) if (l.text.trim()) lines.push(l.text.trim());
    }
    return lines;
  } finally { await worker.terminate(); }
}

export const browserLibs = { pdf, xlsx, ocr };
