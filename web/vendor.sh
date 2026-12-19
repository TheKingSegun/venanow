#!/bin/sh
# Copy the statement reader's libraries into web/vendor so they are served from VenaNow's
# own address (browsers only run PDF and OCR workers from the page's own origin).
# Runs on Netlify before deploy, and locally with: sh vendor.sh
set -eu
cd "$(dirname "$0")"
if [ ! -d node_modules/pdfjs-dist ]; then npm install --no-audit --no-fund --omit=dev >/dev/null; fi
rm -rf vendor && mkdir -p vendor/pdfjs vendor/tesseract vendor/xlsx
cp node_modules/pdfjs-dist/build/pdf.min.mjs node_modules/pdfjs-dist/build/pdf.worker.min.mjs vendor/pdfjs/
cp node_modules/tesseract.js/dist/tesseract.min.js node_modules/tesseract.js/dist/worker.min.js vendor/tesseract/
cp node_modules/tesseract.js-core/tesseract-core-simd-lstm.wasm.js node_modules/tesseract.js-core/tesseract-core-lstm.wasm.js vendor/tesseract/
cp node_modules/@tesseract.js-data/eng/4.0.0/eng.traineddata.gz vendor/tesseract/
cp node_modules/xlsx/dist/xlsx.mini.min.js vendor/xlsx/
echo "vendor ready"
