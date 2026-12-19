"""Make First Bank style statement PDFs for the browser reader tests.

Two layouts: narrations top aligned in their cells, and centred (the layout that
puts wrapped narration lines above the date). Both span several pages with the
header repeated, and print the bank's totals so reconciliation can be checked.
"""
import csv, random, sys
from pathlib import Path
from reportlab.lib.pagesizes import A4, landscape
from reportlab.lib import colors
from reportlab.lib.styles import ParagraphStyle
from reportlab.platypus import SimpleDocTemplate, Table, TableStyle, Paragraph, Spacer

ROOT = Path(__file__).resolve().parent.parent
random.seed(7)
NARR = [
    "FBN/GLOVOAPP NIGERIA LTD/VICTORIA ISLA//NG Ref{r}", "FIP CHARGES Ref{r}",
    "FIP:MB:CTI/ADEYEMI TUNDE/TRANSFER FOR LUNCH AND OTHER THINGS Ref{r}",
    "POS TRAN-SHOPRITE LEKKI MALL LAGOS NG Ref{r}", "BAP:CD/FM-1400{r}-ABC/MTN/AirtimePurcha Ref{r}",
    "Stamp Duty Charge on 1 TXNS FRM 01-10-2026 to 01-10 TRANSACTION(S)", "WEB PURCHASE NETFLIX.COM AMSTERDAM Ref{r}",
    "FIP:MB:CTI/FBNMM FD/INVST1 FI/FBNMM FD INVST1 FIN Ref{r}", "POS TRAN-TOTAL ENERGIES FILLING STATION IKOYI Ref{r}",
    "UIP:CHURCH OF GOD MISSION TITHE DECEMBER OFFERING Ref{r}", "ATM WITHDRAWAL-The5ers/London/519878 Ref{r}",
]

def rows(n=70):
    bal, out = 250000.0, []
    day = 1
    for i in range(n):
        if i and i % 4 == 0: day = min(day + 1, 30)
        d = f"{day:02d}-Nov-2026"
        if i in (0, 30):
            amt, dr = 930000.0, False; desc = "NEFT FROM GLOVO NIGERIA SALARY NOV 2026"
        else:
            desc = random.choice(NARR).format(r=f"{100000000+i:012d}")
            amt = 10.75 if desc.startswith("FIP CHARGES") else 50.0 if desc.startswith("Stamp") else round(random.choice([1500, 5000, 12500.5, 3200, 48000, 999.99]), 2)
            dr = True
        bal = round(bal - amt if dr else bal + amt, 2)
        out.append((d, f"S{20000000+i}", desc, d, f"{amt:,.2f}" if dr else "0.00", "0.00" if dr else f"{amt:,.2f}", f"{bal:,.2f}", dr, amt))
    return out

def build(path, valign):
    R = rows()
    tdr = sum(r[8] for r in R if r[7]); tcr = sum(r[8] for r in R if not r[7])
    st = ParagraphStyle("c", fontName="Helvetica", fontSize=7.5, leading=9)
    head = ParagraphStyle("h", fontName="Helvetica", fontSize=9, leading=12)
    doc = SimpleDocTemplate(str(path), pagesize=landscape(A4), leftMargin=28, rightMargin=28, topMargin=28, bottomMargin=28)
    story = [Paragraph("FirstBank STATEMENT OF ACCOUNT", head),
             Paragraph("Account Name: ADEYEMI KOLAWOLE BANJO", head), Paragraph("Account No: 3100000000", head),
             Paragraph("For the period: 01-Nov-2026 to 30-Nov-2026", head),
             Paragraph(f"Opening Balance: 250,000.00 &nbsp; Total Debit: {tdr:,.2f} &nbsp; Total Credit: {tcr:,.2f}", head), Spacer(1, 10)]
    data = [["Trans Date", "Ref. Number", "Transaction Details", "Value Date", "Withdrawal(DR)", "Deposit(CR)", "Balance"],
            ["", "", "Opening Balance", "", "", "", "250,000.00"]]
    for r in R:
        data.append([r[0], r[1], Paragraph(r[2], st), r[3], r[4], r[5], r[6]])
    data.append(["", "", "Closing Balance", "", "", "", R[-1][6]])
    t = Table(data, colWidths=[62, 70, 300, 62, 80, 80, 80], repeatRows=1)
    t.setStyle(TableStyle([("GRID", (0, 0), (-1, -1), 0.5, colors.grey), ("FONT", (0, 0), (-1, -1), "Helvetica", 7.5),
                           ("VALIGN", (0, 0), (-1, -1), valign), ("ALIGN", (4, 1), (-1, -1), "RIGHT")]))
    story += [t, Spacer(1, 10), Paragraph(f"Closing Balance: {R[-1][6]}", head),
              Paragraph("Please report any discrepancy to firstcontact@firstbanknigeria.com", head)]
    doc.build(story)

out = Path(sys.argv[1] if len(sys.argv) > 1 else ROOT / "tests/web/fixtures")
out.mkdir(parents=True, exist_ok=True)
build(out / "firstbank_top.pdf", "TOP")
build(out / "firstbank_middle.pdf", "MIDDLE")
print("written", out)
