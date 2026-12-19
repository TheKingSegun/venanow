"""Dump the Python pipeline's output for the browser reader's parity tests."""
import json, sys
from pathlib import Path
from pipeline.processor import run_pipeline
from pipeline.envelopes import HolderProfile

ROOT = Path(__file__).resolve().parent.parent
files = [ROOT / "sample_data" / f for f in ("sample_statement_gtbank.csv", "sample_statement_firstbank.csv")] + \
        [ROOT / "tests/web/fixtures" / f for f in ("firstbank_top.pdf", "firstbank_middle.pdf")]
out = {}
for f in files:
    holder = HolderProfile(full_name="ADEYEMI KOLAWOLE BANJO", surname="ADEYEMI") if "firstbank" in f.name else None
    r = run_pipeline(f, holder=holder)
    df = r.transactions.sort_values("line_no")
    out[f.name] = {"recon": r.reconciliation, "rows": [
        {k: (None if (isinstance(v, float) and v != v) else (str(v) if k in ("tx_date",) else v))
         for k, v in row.items() if k in ("tx_date", "description", "raw_desc", "amount", "tx_type", "balance", "fingerprint",
                                          "category", "envelope", "envelope_source", "is_recurring", "recurring_group", "merchant", "channel")}
        for row in df.to_dict(orient="records")]}
json.dump(out, open(sys.argv[1], "w"), indent=0, default=str)
print({k: (len(v["rows"]), v["recon"].get("matches")) for k, v in out.items()})
