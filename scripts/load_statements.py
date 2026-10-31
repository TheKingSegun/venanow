"""
scripts/load_statements.py

Run the VenaNow pipeline on one or more statements and load the results into
the database: account, upload (with the bank's stated totals), and every
transaction with its category and budget envelope.

    python -m scripts.load_statements --email you@example.com \
        --rules config/envelopes.local.json statements/*.pdf > load.sql

Prints SQL by default, so it can be reviewed or run in the Supabase SQL
editor. With --execute and DATABASE_URL set, it runs the SQL directly.

Safe to re-run: transactions are keyed by fingerprint (date, amount,
narration, running balance) and a statement already loaded is skipped.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

import pandas as pd

from pipeline.processor import run_pipeline
from pipeline.envelopes import HolderProfile


def q(v) -> str:
    """SQL literal."""
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return "NULL"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, (int, float)):
        return repr(round(float(v), 4))
    return "'" + str(v).replace("'", "''") + "'"


def _date(v) -> str:
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return "NULL"
    return q(pd.to_datetime(v, dayfirst=True).date().isoformat())


def build_sql(email: str, files: list[Path], rules_path: str | None, holder: HolderProfile | None) -> str:
    me = f"(SELECT id FROM users WHERE email = {q(email)})"
    out = ["BEGIN;"]
    for f in files:
        r = run_pipeline(f, holder=holder, user_rules_path=rules_path)
        m, rec, df = r.statement_meta, r.reconciliation, r.transactions.copy()
        bank = r.bank_detected or "Unknown"
        acct_no = m.get("account_number")
        acct = (f"(SELECT id FROM bank_accounts WHERE user_id = {me} AND bank_name = {q(bank)} "
                f"AND account_number IS NOT DISTINCT FROM {q(acct_no)} LIMIT 1)")

        out.append(f"-- {f.name}: {len(df)} transactions, reconciled={rec.get('matches')}")
        out.append(
            f"INSERT INTO bank_accounts (user_id, bank_name, account_number, account_name, account_type) "
            f"SELECT {me}, {q(bank)}, {q(acct_no)}, {q(m.get('account_name'))}, 'savings' "
            f"WHERE NOT EXISTS (SELECT 1 FROM bank_accounts WHERE user_id = {me} AND bank_name = {q(bank)} "
            f"AND account_number IS NOT DISTINCT FROM {q(acct_no)});"
        )
        upload = (f"(SELECT id FROM statement_uploads WHERE user_id = {me} AND filename = {q(f.name)} "
                  f"ORDER BY created_at DESC LIMIT 1)")
        out.append(
            "INSERT INTO statement_uploads (user_id, account_id, filename, file_type, file_size_kb, bank_detected, "
            "period_start, period_end, tx_count, status, processed_at, stated_debit, stated_credit, parsed_debit, "
            "parsed_credit, opening_balance, closing_balance, reconciled) "
            f"SELECT {me}, {acct}, {q(f.name)}, {q(f.suffix.lstrip('.').lower())}, {int(f.stat().st_size / 1024)}, "
            f"{q(bank)}, {_date(m.get('period_start') or r.period_start)}, {_date(m.get('period_end') or r.period_end)}, "
            f"{len(df)}, 'done', NOW(), {q(rec.get('stated_debit'))}, {q(rec.get('stated_credit'))}, "
            f"{q(rec.get('parsed_debit'))}, {q(rec.get('parsed_credit'))}, {q(m.get('opening_balance'))}, "
            f"{q(m.get('closing_balance'))}, {q(rec.get('matches'))} "
            f"WHERE NOT EXISTS (SELECT 1 FROM statement_uploads WHERE user_id = {me} AND filename = {q(f.name)});"
        )

        # Keep the bank's own line order (cleaning sorts by date and amount)
        df = df.sort_values("line_no").reset_index(drop=True)
        rows = []
        for i, t in df.iterrows():
            rows.append("(" + ", ".join([
                q(str(t["tx_date"])), q(None if pd.isna(t.get("value_date")) else str(t["value_date"])),
                q(t["description"]), q(t["raw_desc"]), q(float(t["amount"])), q(t["tx_type"]),
                q(None if pd.isna(t["balance"]) else float(t["balance"])), q(t.get("reference")),
                q(t.get("channel")), q(t.get("merchant")), q(t.get("bank")), q(t.get("classified_by", "rule")),
                q(float(t.get("confidence", 0.5))), q(bool(t.get("is_recurring", False))),
                q(t.get("recurring_group")), q(t["fingerprint"]), q(t.get("category")),
                q(t["envelope"]), q(t["envelope_source"]), q(float(t["envelope_confidence"])), str(i + 1),
            ]) + ")")
        out.append(
            "INSERT INTO transactions (user_id, account_id, upload_id, category_id, tx_date, value_date, description, "
            "raw_description, amount, tx_type, balance, reference, channel, merchant, bank_detected, classified_by, "
            "confidence, is_recurring, recurring_group, fingerprint, envelope, envelope_source, envelope_confidence, "
            "statement_line)\n"
            f"SELECT {me}, {acct}, {upload}, c.id, v.tx_date::date, v.value_date::date, v.description, v.raw_description, "
            "v.amount, v.tx_type, v.balance, v.reference, v.channel, v.merchant, v.bank_detected, v.classified_by, "
            "v.confidence, v.is_recurring, v.recurring_group, v.fingerprint, v.envelope, v.envelope_source, "
            "v.envelope_confidence, v.statement_line\nFROM (VALUES\n  " + ",\n  ".join(rows) + "\n) AS v(tx_date, "
            "value_date, description, raw_description, amount, tx_type, balance, reference, channel, merchant, "
            "bank_detected, classified_by, confidence, is_recurring, recurring_group, fingerprint, category, envelope, "
            "envelope_source, envelope_confidence, statement_line)\n"
            "LEFT JOIN categories c ON c.slug = v.category\n"
            "ON CONFLICT (fingerprint) DO NOTHING;"
        )
    out.append("COMMIT;")
    return "\n".join(out)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("files", nargs="+", type=Path)
    ap.add_argument("--email", required=True, help="email of the users row the data belongs to")
    ap.add_argument("--rules", help="personal envelope rules JSON (kept out of git)")
    ap.add_argument("--holder", help="account holder name as printed; read from the statement if omitted")
    ap.add_argument("--surname", help="holder's surname, for family transfers")
    ap.add_argument("--execute", action="store_true", help="run against DATABASE_URL instead of printing")
    a = ap.parse_args()

    holder = HolderProfile(a.holder, a.surname or a.holder.split()[0]) if a.holder else None
    sql = build_sql(a.email, a.files, a.rules, holder)
    if not a.execute:
        print(sql)
        return 0
    import psycopg  # only needed for --execute
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        conn.execute(sql)
    print(f"Loaded {len(a.files)} statement(s).", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
