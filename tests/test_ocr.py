"""
Tests for scanned statements: the line grammar, direction from the running
balance, Tesseract on a rendered scan, and the Claude vision fallback (mocked,
so no network or API key is needed).
"""

import json
import shutil
from pathlib import Path

import pytest

from pipeline.ocr import parse_statement_lines, needs_scan, scan_statement, claude_extract

HAS_TESSERACT = shutil.which("tesseract") is not None
FONT = Path("/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf")

LINES = [
    "Opening Balance 100,000.00",
    "02-Oct-2026 S10000001 FBN/GLOVOAPP NIGERIA LTD 01-Oct-2026 5,000.00 0.00 95,000.00",
    "Ref000000000001",
    "03-Oct-2026 S10000002 NEFT FROM:102026 03-Oct-2026 0.00 500,000.00 595,000.00",
    "Please report any discrepancies in this statement within 15 days of receipt.",
    "Trans Date Ref. Number Transaction Details Value Date Withdrawal(DR) Deposit(CR) Balance",
    "04-Oct-2026 $10000003 FIP:MB:OPY/TUNDE BAKARE 04-Oct-2026 2,000.00 0.00 593,000.00",
    "Closing Balance 593,000.00",
]


class TestLineGrammar:

    def test_direction_comes_from_the_balance(self):
        df, q = parse_statement_lines(LINES)
        assert list(df["tx_type"]) == ["debit", "credit", "debit"]
        assert list(df["amount"]) == [5000.0, 500000.0, 2000.0]
        assert q["chain_ratio"] == 1.0 and q["opening_balance"] == 100000.0

    def test_columns_in_any_order_still_give_direction(self):
        # OCR can swap the debit and credit columns; the balance settles it
        lines = ["Opening Balance 1,000.00", "05-Oct-2026 SHOP 0.00 250.00 750.00"]
        df, _ = parse_statement_lines(lines)
        assert df.iloc[0]["tx_type"] == "debit" and df.iloc[0]["amount"] == 250.0

    def test_continuation_lines_join_and_page_furniture_is_dropped(self):
        df, _ = parse_statement_lines(LINES)
        assert df.iloc[0]["description"].endswith("Ref000000000001")
        assert "Please report" not in " ".join(df["description"])
        assert "Withdrawal" not in " ".join(df["description"])

    def test_reference_column_and_dollar_misread(self):
        df, _ = parse_statement_lines(LINES)
        assert list(df["reference"]) == ["S10000001", "S10000002", "S10000003"]
        assert "S10000003" not in df.iloc[2]["description"]

    def test_dates_are_iso(self):
        df, _ = parse_statement_lines(["Opening Balance 10.00", "05/10/2026 X 5.00 15.00"])
        assert df.iloc[0]["date"] == "2026-10-05"


def _render(lines, path):
    from PIL import Image, ImageDraw, ImageFont
    font = ImageFont.truetype(str(FONT), 30)
    img = Image.new("RGB", (2400, 120 + 60 * len(lines)), "white")
    d = ImageDraw.Draw(img)
    for i, line in enumerate(lines):
        d.text((60, 60 + i * 60), line, fill="black", font=font)
    img.save(path)
    return path


SCAN_LINES = [
    "Account Name: ADEYEMI KOLAWOLE BANJO",
    "Total Credit: 500,000.00   Total Debit: 7,000.00",
    "Opening Balance 100,000.00",
    "02-Oct-2026 S10000001 FBN/GLOVOAPP NIGERIA LTD 5,000.00 0.00 95,000.00",
    "03-Oct-2026 S10000002 NEFT FROM:102026 0.00 500,000.00 595,000.00",
    "04-Oct-2026 S10000003 FIP:MB:OPY/TUNDE BAKARE 2,000.00 0.00 593,000.00",
    "Closing Balance 593,000.00",
]


@pytest.mark.skipif(not (HAS_TESSERACT and FONT.exists()), reason="needs tesseract and a TrueType font")
class TestTesseract:

    def test_image_is_detected_as_scan(self, tmp_path):
        assert needs_scan(_render(SCAN_LINES, tmp_path / "s.png"))

    def test_text_pdf_is_not_a_scan(self):
        sample = Path(__file__).parent.parent / "sample_data" / "sample_statement_firstbank.csv"
        assert not needs_scan(sample)

    def test_rendered_scan_reconciles(self, tmp_path):
        res = scan_statement(_render(SCAN_LINES, tmp_path / "s.png"))
        assert res.method.startswith("tesseract")
        assert res.quality["rows"] == 3 and res.quality["chain_ratio"] == 1.0
        assert res.meta["total_debit"] == 7000.0 and res.meta["account_name"].startswith("ADEYEMI")

    def test_full_pipeline_on_a_photo(self, tmp_path):
        from pipeline.processor import run_pipeline
        r = run_pipeline(_render(SCAN_LINES, tmp_path / "s.jpg"))
        assert r.statement_meta["scan_method"].startswith("tesseract")
        assert r.reconciliation["matches"] is True
        assert set(r.transactions["envelope"]) >= {"food_delivery", "salary"}


class TestClaudeFallback:

    def _reply(self, payload):
        return {"content": [{"type": "text", "text": "```json\n" + json.dumps(payload) + "\n```"}]}

    def test_extract_parses_json_and_checks_chain(self):
        from PIL import Image
        seen = {}

        def post(body):
            seen["body"] = body
            return self._reply({"opening_balance": 100000, "total_debit": 5000, "total_credit": 0,
                                "transactions": [{"date": "2026-10-02", "description": "GLOVO", "debit": 5000,
                                                  "credit": 0, "balance": 95000, "reference": "S1"}]})

        df, extra = claude_extract([Image.new("RGB", (400, 300), "white")], "test-key", post=post)
        assert df.iloc[0]["tx_type"] == "debit" and extra["quality"]["chain_ratio"] == 1.0
        block = seen["body"]["messages"][0]["content"][0]
        assert block["type"] == "image" and block["source"]["media_type"] == "image/jpeg"

    @pytest.mark.skipif(not HAS_TESSERACT, reason="needs tesseract")
    def test_unreadable_scan_falls_back_to_claude(self, tmp_path):
        from PIL import Image
        blank = tmp_path / "blank.png"
        Image.new("RGB", (1200, 900), "white").save(blank)
        payload = {"opening_balance": 1000, "total_debit": 200, "total_credit": 0,
                   "transactions": [{"date": "2026-10-02", "description": "POS SHOP", "debit": 200,
                                     "credit": 0, "balance": 800}]}
        res = scan_statement(blank, api_key="test-key", claude_post=lambda body: self._reply(payload))
        assert res.method == "claude" and len(res.df) == 1

    @pytest.mark.skipif(not HAS_TESSERACT, reason="needs tesseract")
    def test_without_a_key_the_scan_is_flagged_not_guessed(self, tmp_path, monkeypatch):
        from PIL import Image
        monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
        blank = tmp_path / "blank.png"
        Image.new("RGB", (1200, 900), "white").save(blank)
        res = scan_statement(blank)
        assert res.df.empty and res.warnings
