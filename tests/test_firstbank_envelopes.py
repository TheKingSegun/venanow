"""
Tests for First Bank statements, the ingestion fixes found on real First Bank
PDFs, and the budget envelope stage.
"""

import json
from pathlib import Path

import pandas as pd
import pytest

from pipeline.ingestion import ingest_statement, _is_header_row, _parse_pdf_table
from pipeline.envelopes import (
    assign_envelope, assign_envelopes, HolderProfile, load_user_rules, ENVELOPES,
    envelope_catalogue,
)
from pipeline.processor import run_pipeline
from utils.currency import sniff_bank_profile

SAMPLE = Path(__file__).parent.parent / "sample_data" / "sample_statement_firstbank.csv"
HOLDER = HolderProfile(full_name="ADEYEMI KOLAWOLE BANJO", surname="ADEYEMI")


# ── Ingestion ─────────────────────────────────────────────────────────────────

class TestFirstBankIngestion:

    def test_profile_is_sniffed(self):
        cols = ["Trans Date", "Ref. Number", "Transaction Details", "Value Date",
                "Withdrawal(DR)", "Deposit(CR)", "Balance"]
        assert sniff_bank_profile(cols).bank_name == "First Bank"

    def test_csv_parses_every_row_with_balances(self):
        df = ingest_statement(SAMPLE)
        assert len(df) == 14
        assert df["balance"].notna().all()
        assert df.loc[df["tx_type"] == "credit", "amount"].sum() == pytest.approx(500_000.00)
        assert df.loc[df["tx_type"] == "debit", "amount"].sum() == pytest.approx(466_071.50)

    def test_same_day_identical_charges_are_both_kept(self):
        # Two N10.75 FIP charges on one day are separate lines: the balance moved.
        df = run_pipeline(SAMPLE).transactions
        fees = df[(df["amount"] == 10.75)]
        assert len(fees) == 2
        assert fees["fingerprint"].nunique() == 2

    def test_account_summary_box_is_not_a_header(self):
        summary = ["Account No:", "3100000000", "", "Pending Debit:", "(4,392.89)"]
        assert _is_header_row(summary) is False
        header = ["Trans Date", "Ref. Number", "Transaction Details", "Value Date",
                  "Withdrawal(DR)", "Deposit(CR)", "Balance"]
        assert _is_header_row(header) is True

    def test_total_energies_row_survives_pdf_table_parse(self):
        table = [
            ["Trans Date", "Transaction Details", "Withdrawal(DR)", "Deposit(CR)", "Balance"],
            ["", "Opening Balance", "", "", "100,000.00"],
            ["03-Oct-2026", "POS TOTAL ENERGIES FILLING STATION", "15,000.00", "0.00", "85,000.00"],
            ["", "Closing Balance", "", "", "85,000.00"],
        ]
        rows = _parse_pdf_table(table)["rows"]
        assert len(rows) == 1
        assert "TOTAL ENERGIES" in rows[0]["transaction details"]


# ── Envelopes ─────────────────────────────────────────────────────────────────

class TestEnvelopes:

    @pytest.mark.parametrize("desc,tx_type,amount,expected", [
        ("FBN/GLOVOAPP NIGERIA LTD/VICTORIA ISLA//NG Ref000000000001", "debit", 5000, "food_delivery"),
        ("ONLINE PAYMENT- Glovo__t6621496596i1645/0/519878", "debit", 4000, "food_delivery"),
        ("FIP CHARGES Ref000000000002", "debit", 10.75, "bank_fees"),
        ("Stamp Duty Charge on 1 TXNS", "debit", 50, "bank_fees"),
        ("BAP:CD/FM-1400/MTN/AirtimePurcha", "debit", 1000, "data_airtime"),
        ("FBN/ANTHROPIC* CLAUDE SUB/SAN FRANCISCO//US", "debit", 28000, "subscriptions"),
        ("FBN/GOOGLEPLAY/VICTORIA ISLA//NG", "debit", 5150, "app_store"),
        ("ATM WITHDRAWAL-The5ers/London/519878", "debit", 170000, "trading"),
        ("FIP:MB:CTI/FBNMM FD/INVST1 FI/FBNMM FD INVST1 FIN", "debit", 100000, "savings"),
        ("POS TRAN-FLYFORVALUE AVIATION CO/LA/NG", "debit", 191000, "work_travel"),
        ("POS TRAN-HOTEL PREMIUM LIMITED/LA/NG", "debit", 130000, "work_travel"),
        ("POS TRAN-HOTEL PREMIUM LIMITED/LA/NG", "debit", 2200, "eating_out"),
        ("UIP:MB:ACC/CELEBRATION CHURCH/CELEBRATION CHURCH I", "debit", 2000, "giving"),
        ("POS TRAN-OPAY iFitness Orchid/LA/NG", "debit", 1800, "fun"),
        ("NEFT FROM:092026 Ref32510144168", "credit", 932197, "salary"),
        ("FIP:OPY/Glovoapp Nigeria L/CONCUR/TRANSPORT REIMB-", "credit", 78500, "reimbursement"),
        ("FIP:OPY/Glovoapp Nigeria L/MEAL ALLOWANCE PH TRIP-", "credit", 60000, "reimbursement"),
    ])
    def test_builtin_rules(self, desc, tx_type, amount, expected):
        env, source, conf = assign_envelope(desc, tx_type, amount)
        assert env == expected
        assert source == "rule"

    def test_own_account_transfer_needs_two_name_tokens(self):
        # Bank truncates names: "ADEYEMI KOLA" is a prefix of "KOLAWOLE"
        env, source, _ = assign_envelope(
            "FIP:MB:GTB/ADEYEMI KOLA/ADEYEMI KOLAWOLE", "debit", 100000, holder=HOLDER)
        assert (env, source) == ("own_transfer_out", "holder")
        env, _, _ = assign_envelope(
            "FIP:GTB/ADEYEMI KOLAW/Outward Transfer", "credit", 50000, holder=HOLDER)
        assert env == "own_transfer_in"

    def test_surname_only_is_family(self):
        env, source, _ = assign_envelope(
            "FIP:MB:OPY/ADEYEMI SADE/ADEYEMI SADE/NONE", "debit", 20000, holder=HOLDER)
        assert (env, source) == ("family_support", "holder")

    def test_unmatched_transfers_split_by_amount(self):
        small, _, c1 = assign_envelope("FIP:MB:OPY/TUNDE BAKARE/TUNDE BAKARE", "debit", 2000)
        large, _, c2 = assign_envelope("FIP:MB:UBA/CHIDI OKAFOR/CHIDI OKAFOR", "debit", 25000)
        assert (small, large) == ("transport", "transfers_people")
        assert c1 < 0.6 and c2 < 0.6  # low confidence: these go to the review queue

    def test_unmatched_card_purchase_is_one_off(self):
        env, _, conf = assign_envelope("POS TRAN-ALASAN MUSTAPHA/LA/NG/03102026", "debit", 20400)
        assert env == "one_offs" and conf < 0.6

    def test_user_rules_win_over_builtin(self, tmp_path):
        p = tmp_path / "rules.json"
        p.write_text(json.dumps([
            {"envelope": "loan_repayment", "patterns": ["korapay"], "tx_type": "debit"},
            {"envelope": "giving", "patterns": ["chidi okafor"], "tx_type": "debit"},
        ]))
        rules = load_user_rules(p)
        assert assign_envelope("ONLINE PAYMENT-isc-qLX/www.korapay", "debit", 150995,
                               user_rules=rules)[0] == "loan_repayment"
        env, source, _ = assign_envelope("FIP:MB:UBA/CHIDI OKAFOR/CHIDI OKAFOR", "debit",
                                         25000, user_rules=rules)
        assert (env, source) == ("giving", "user")

    def test_unknown_envelope_in_user_rules_is_rejected(self, tmp_path):
        p = tmp_path / "rules.json"
        p.write_text(json.dumps([{"envelope": "holidays", "patterns": ["x"]}]))
        with pytest.raises(ValueError):
            load_user_rules(p)

    def test_every_row_gets_a_known_envelope_and_group(self):
        df = run_pipeline(SAMPLE, holder=HOLDER).transactions
        assert df["envelope"].isin(ENVELOPES.keys()).all()
        assert df["envelope_group"].notna().all()
        assert set(df["envelope"]) >= {"food_delivery", "bank_fees", "salary", "own_transfer_out",
                                       "family_support", "trading", "savings", "subscriptions"}

    def test_total_energies_purchase_is_transport(self):
        df = run_pipeline(SAMPLE, holder=HOLDER).transactions
        row = df[df["raw_desc"].str.contains("TOTAL ENERGIES")]
        assert len(row) == 1 and row.iloc[0]["envelope"] == "transport"

    def test_catalogue_slugs_are_unique(self):
        cat = envelope_catalogue()
        assert len({c["slug"] for c in cat}) == len(cat)
