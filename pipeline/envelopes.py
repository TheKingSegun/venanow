"""
pipeline/envelopes.py

Budget envelopes: the categories a person actually budgets with.

VenaNow's classifier answers "what kind of spending is this?" with eleven
broad categories (food, transport, transfers...). A budget needs a sharper
question: "which envelope does this come out of?" Food delivery and groceries
are both food, but only one of them is the habit worth capping.

This stage runs after the classifier and adds four columns:

    envelope            slug of the budget envelope, e.g. "food_delivery"
    envelope_group      needs / wants / debt / savings / transfer / work /
                        income / pass_through
    envelope_source     "rule", "holder", "amount", "category" or "user"; the
                        database later adds "manual" (set by hand) and "learned"
                        (follows the person's earlier answers, migration 007)
    envelope_confidence 0.0 to 1.0, kept so uncertain lines can be reviewed

Order of evaluation (first match wins, specific before generic):

    1. User rules (personal: names of people, one-off merchants). These live
       in the database or a local JSON file, never in this public module.
    2. Account-holder rules: transfers to the holder's own accounts and to
       people who share the holder's surname (family).
    3. Built-in merchant rules for Lagos.
    4. Amount rules for unmatched transfers and card purchases.
    5. Fallback from the broad category.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import pandas as pd

from utils.logger import logger


# ── Envelope catalogue ────────────────────────────────────────────────────────
# slug: (display name, group, kind)
#   kind "spend": the target is a ceiling; going over is the gap
#   kind "save":  the target is a floor; falling short is the gap

ENVELOPES: dict[str, tuple[str, str, str]] = {
    # Needs
    "rent":               ("Rent",                      "needs",        "save"),
    "groceries":          ("Groceries",                 "needs",        "spend"),
    "eating_out":         ("Eating out",                "needs",        "spend"),
    "family_support":     ("Family support",            "needs",        "spend"),
    "transport":          ("Transport and vendors",     "needs",        "spend"),
    "data_airtime":       ("Data and airtime",          "needs",        "spend"),
    "utilities":          ("Utilities",                 "needs",        "spend"),
    "bank_fees":          ("Bank fees",                 "needs",        "spend"),
    "giving":             ("Giving",                    "needs",        "spend"),
    # Wants
    "food_delivery":      ("Food delivery",             "wants",        "spend"),
    "transfers_people":   ("Random transfers",          "wants",        "spend"),
    "subscriptions":      ("Subscriptions",             "wants",        "spend"),
    "app_store":          ("App store purchases",       "wants",        "spend"),
    "fun":                ("Fun: gym, shopping, events","wants",        "spend"),
    "one_offs":           ("Random one-offs",           "wants",        "spend"),
    "trading":            ("Trading / prop firm",       "wants",        "spend"),
    # Debt
    "loan_repayment":     ("Loan repayment",            "debt",         "spend"),
    # Savings
    "savings":            ("Savings and investments",   "savings",      "save"),
    # Movements that are not spending
    "own_transfer_out":   ("To own account",            "transfer",     "none"),
    "own_transfer_in":    ("From own account",          "transfer",     "none"),
    "work_travel":        ("Work travel (claimable)",   "work",         "none"),
    "pass_through":       ("Pass-through",              "pass_through", "none"),
    # Income
    "salary":             ("Salary",                    "income",       "income"),
    "reimbursement":      ("Employer reimbursement",    "income",       "income"),
    "refund":             ("Refund",                    "income",       "income"),
    "other_income":       ("Gifts and repayments",      "income",       "income"),
}


@dataclass
class Rule:
    envelope: str
    patterns: list[str]
    tx_type: Optional[str] = None        # "debit", "credit" or None for both
    min_amount: Optional[float] = None
    max_amount: Optional[float] = None
    confidence: float = 0.95
    _compiled: list[re.Pattern] = field(default_factory=list, repr=False)

    def __post_init__(self) -> None:
        self._compiled = [re.compile(p, re.IGNORECASE) for p in self.patterns]

    def matches(self, desc: str, tx_type: str, amount: float) -> bool:
        if self.tx_type and self.tx_type != tx_type:
            return False
        if self.min_amount is not None and amount < self.min_amount:
            return False
        if self.max_amount is not None and amount >= self.max_amount:
            return False
        return any(p.search(desc) for p in self._compiled)


# ── Built-in rules (merchants and narration formats, never personal names) ───
# Patterns avoid \b around brand names on purpose: Nigerian narrations glue
# words together ("GLOVOAPP", "AirtimePurcha", "Glovo__t66...").

BUILTIN_RULES: list[Rule] = [
    # Credits
    Rule("reimbursement", [r"concur", r"reimb", r"allowance", r"per\s*diem"], tx_type="credit"),
    Rule("salary",        [r"salary", r"payroll", r"^neft from", r"\bneft\b"], tx_type="credit"),
    Rule("refund",        [r"refund", r"reversal", r"cpwinward.*glo\s*voapp"], tx_type="credit"),

    # Fees and levies
    Rule("bank_fees", [r"charges?\b", r"stamp duty", r"sms alert", r"mntce", r"maintenance fee",
                       r"^vat on", r"\blevy\b", r"commission",
                       # survives OCR misreads of "Stamp Duty Charge on N TXNS FRM ... TRANSACTION(S)"
                       r"\btxns\s+frm\b", r"ref\d+\s+t\w*sactions?\(s\)"], tx_type="debit"),

    # Savings and investments
    Rule("savings", [r"fbnmm", r"money market", r"mutual fund", r"cowrywise", r"piggyvest",
                     r"risevest", r"bamboo", r"chaka", r"trove", r"treasury bill", r"t-bill",
                     r"\bfd\b.*invst", r"fixed deposit", r"stanbic\s*ibtc\s*asset",
                     r"arm\s*investment", r"meristem"], tx_type="debit"),

    # Trading and prop firms (speculation, not investment)
    Rule("trading", [r"the[5s]ers", r"ftmo", r"fundednext", r"funded\s*trader", r"prop\s*firm",
                     r"trade\s*the\s*pool", r"myforexfunds", r"deriv", r"exness", r"hfmarkets",
                     r"hotforex", r"binance", r"bybit", r"octafx"], tx_type="debit"),

    # Digital loans
    Rule("loan_repayment", [r"fairmoney", r"carbon\s*loan", r"palmcredit", r"renmoney",
                            r"branch\s*int", r"lcredit", r"okash", r"easemoni",
                            r"loan\s*repay"], tx_type="debit"),

    # Food
    Rule("food_delivery", [r"glovo", r"chowdeck", r"jumia\s*food", r"heyfood", r"foodcourt",
                           r"bolt\s*food", r"chops"], tx_type="debit"),
    Rule("groceries", [r"supermarket", r"shoprite", r"\bspar\b", r"ebeano", r"prince\s*ebeano",
                       r"justrite", r"market\s*square", r"grocer", r"hubmart", r"addide"],
         tx_type="debit"),
    Rule("eating_out", [r"food\s*concepts", r"chicken\s*republic", r"\bkfc\b", r"domino",
                        r"bistro", r"restaurant", r"\bcafe\b", r"creamery", r"cold\s*stone",
                        r"barcelos", r"tastee", r"sweet\s*sensation", r"mr\s*biggs",
                        r"kilimanjaro", r"cafe\s*neo", r"lounge", r"suya"], tx_type="debit"),
    Rule("eating_out", [r"hotel"], tx_type="debit", max_amount=20_000, confidence=0.70),

    # Work travel (large hotel, flights)
    Rule("work_travel", [r"aviation", r"air\s*peace", r"arik", r"ibom\s*air", r"united\s*nigeria",
                         r"overland\s*airways", r"flight", r"airline", r"hotel"],
         tx_type="debit", min_amount=20_000, confidence=0.80),

    # Subscriptions and app stores
    Rule("app_store", [r"google\s*play", r"googleplay", r"app\s*store"], tx_type="debit"),
    Rule("subscriptions", [r"anthropic", r"claude", r"openai", r"chatgpt", r"apple\.com",
                           r"netflix", r"spotify", r"youtube", r"dstv", r"gotv", r"showmax",
                           r"canva", r"notion", r"microsoft", r"icloud", r"github"],
         tx_type="debit"),

    # Phone, data, utilities
    Rule("data_airtime", [r"airtime", r"data\s*(bundle|sub|purch)", r"\bmtnn?\b", r"airtel",
                          r"\bglo\b", r"9mobile"], tx_type="debit"),
    Rule("utilities", [r"ekedc", r"ikedc", r"electric", r"prepaid\s*token", r"lawma",
                       r"spectranet", r"smile\s*comm", r"water\s*bill", r"gas\s*refill"],
         tx_type="debit"),

    # Fun and wellbeing
    Rule("fun", [r"fitness", r"\bgym\b", r"cinema", r"filmhouse", r"genesis", r"events?\b",
                 r"ticket", r"spa\b", r"salon", r"barb"], tx_type="debit"),

    # Giving
    Rule("giving", [r"church", r"tithe", r"offering", r"mosque", r"charity", r"foundation\b",
                    r"ministr"], tx_type="debit"),

    # Transport by name
    Rule("transport", [r"\buber\b", r"\bbolt\b(?!\s*food)", r"indrive", r"gokada", r"rida",
                       r"filling\s*station", r"total\s*energies", r"petrol", r"\bfuel\b",
                       r"lcc\b", r"toll"], tx_type="debit"),
]

# Narration markers of a transfer to a person (FirstBank FIP/UIP/CIP/IIP, NIP,
# generic "transfer to") and of a card or POS purchase.
TRANSFER_RE = re.compile(r"^(fip|uip|cip|iip|nip|fbnmobile)[:/]|transfer\s+to|trf\s+to|\bmb:", re.I)
CARD_RE = re.compile(r"^pos\s*tran|online\s*payment|web\s*purchase|^t\s+\w|atm\s*withdrawal", re.I)

SMALL_TRANSFER_LIMIT = 10_000   # under this, a transfer to a person is treated as transport/vendor

CATEGORY_FALLBACK: dict[str, str] = {
    "food": "eating_out",
    "transport": "transport",
    "rent": "rent",
    "utilities": "utilities",
    "subscriptions": "subscriptions",
    "business": "one_offs",
    "transfers": "transfers_people",
    "miscellaneous": "one_offs",
    "income": "other_income",
    "freelance": "other_income",
    "investment": "other_income",
}


# ── Account holder ────────────────────────────────────────────────────────────

@dataclass
class HolderProfile:
    """Who owns the statement, used to spot own-account and family transfers."""
    full_name: str = ""
    surname: str = ""

    @property
    def tokens(self) -> list[str]:
        return [t for t in re.split(r"[^a-z]+", self.full_name.lower()) if len(t) >= 4]

    def name_hits(self, desc: str) -> tuple[int, bool]:
        """
        Count holder name tokens in a narration. Banks truncate names
        ("ADEYEMI KOLAW"), so a word that is a 4+ letter prefix of a token counts.
        Returns (hits, surname_hit).
        """
        words = [w for w in re.split(r"[^a-z]+", desc.lower()) if len(w) >= 4]
        hits, surname_hit = 0, False
        sur = self.surname.lower()
        for tok in self.tokens:
            if any(tok.startswith(w) or w.startswith(tok) for w in words):
                hits += 1
                if tok == sur:
                    surname_hit = True
        return hits, surname_hit


def rules_from_rows(rows: list[dict]) -> list[Rule]:
    """
    Build rules from envelope_rules rows (the database form of personal rules).
    Lower priority numbers run first. A pattern that is not a valid regex is
    skipped rather than failing the whole upload.
    """
    rules = []
    for r in sorted(rows or [], key=lambda x: (x.get("priority") or 100, str(x.get("created_at") or ""))):
        if r.get("envelope") not in ENVELOPES and not str(r.get("envelope", "")).startswith("c_"):
            continue
        try:
            rules.append(Rule(
                envelope=r["envelope"], patterns=[r["pattern"]], tx_type=r.get("tx_type"),
                min_amount=float(r["min_amount"]) if r.get("min_amount") is not None else None,
                max_amount=float(r["max_amount"]) if r.get("max_amount") is not None else None,
                confidence=0.99,
            ))
        except re.error as e:
            logger.warning(f"Skipping invalid rule pattern {r.get('pattern')!r}: {e}")
    return rules


def load_user_rules(path: str | Path | None) -> list[Rule]:
    """
    Load personal rules from a JSON file:
        [{"envelope": "giving", "patterns": ["st michael"], "tx_type": "debit"}, ...]
    Personal rules hold names of people and one-off merchants, so they stay
    out of the repository (see config/envelopes.example.json).
    """
    if not path:
        return []
    p = Path(path)
    if not p.exists():
        logger.warning(f"User envelope rules not found at {p}; using built-in rules only.")
        return []
    raw = json.loads(p.read_text())
    rules = []
    for r in raw:
        if r.get("envelope") not in ENVELOPES:
            raise ValueError(f"Unknown envelope '{r.get('envelope')}' in {p}")
        rules.append(Rule(
            envelope=r["envelope"], patterns=r["patterns"], tx_type=r.get("tx_type"),
            min_amount=r.get("min_amount"), max_amount=r.get("max_amount"),
            confidence=r.get("confidence", 0.99),
        ))
    return rules


# ── Assignment ────────────────────────────────────────────────────────────────

def assign_envelope(
    desc: str,
    tx_type: str,
    amount: float,
    category: str = "miscellaneous",
    holder: Optional[HolderProfile] = None,
    user_rules: Optional[list[Rule]] = None,
    small_transfer_limit: float = SMALL_TRANSFER_LIMIT,
) -> tuple[str, str, float]:
    """Return (envelope_slug, source, confidence) for one transaction."""
    desc = desc or ""

    for rule in user_rules or []:
        if rule.matches(desc, tx_type, amount):
            return rule.envelope, "user", rule.confidence

    if holder and holder.full_name:
        hits, surname_hit = holder.name_hits(desc)
        if hits >= 2:
            return ("own_transfer_out" if tx_type == "debit" else "own_transfer_in"), "holder", 0.90
        if hits == 1 and surname_hit and tx_type == "debit":
            return "family_support", "holder", 0.75

    for rule in BUILTIN_RULES:
        if rule.matches(desc, tx_type, amount):
            return rule.envelope, "rule", rule.confidence

    if tx_type == "debit":
        if TRANSFER_RE.search(desc):
            if amount < small_transfer_limit:
                return "transport", "amount", 0.55
            return "transfers_people", "amount", 0.55
        if CARD_RE.search(desc):
            return "one_offs", "amount", 0.50

    if tx_type == "credit":
        return "other_income", "category", 0.50

    return CATEGORY_FALLBACK.get(category, "one_offs"), "category", 0.45


def assign_envelopes(
    df: pd.DataFrame,
    holder: Optional[HolderProfile] = None,
    user_rules: Optional[list[Rule]] = None,
    small_transfer_limit: float = SMALL_TRANSFER_LIMIT,
    groups: Optional[dict[str, str]] = None,
) -> pd.DataFrame:
    """Add envelope, envelope_group, envelope_source and envelope_confidence columns."""
    desc_col = "raw_desc" if "raw_desc" in df.columns else "description"
    out = df.apply(
        lambda r: assign_envelope(
            " ".join(str(r[desc_col]).split()), r["tx_type"], float(r["amount"]),
            r.get("category", "miscellaneous"), holder, user_rules, small_transfer_limit,
        ),
        axis=1, result_type="expand",
    )
    df["envelope"] = out[0]
    df["envelope_source"] = out[1]
    df["envelope_confidence"] = out[2]
    # Custom categories (slugs starting c_) carry their group from the database
    groups = groups or {}
    df["envelope_group"] = df["envelope"].map(lambda e: ENVELOPES[e][1] if e in ENVELOPES else groups.get(e, "wants"))

    low = (df["envelope_confidence"] < 0.6).sum()
    logger.info(f"Envelopes assigned. {low} of {len(df)} lines are low confidence and worth reviewing.")
    return df


def envelope_catalogue() -> list[dict]:
    """Envelope catalogue as rows, for seeding the database."""
    return [
        {"slug": slug, "name": name, "grp": grp, "kind": kind, "sort": i}
        for i, (slug, (name, grp, kind)) in enumerate(ENVELOPES.items())
    ]
