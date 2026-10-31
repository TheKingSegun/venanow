# VenaNow

**Turn a Nigerian bank statement into a clear picture of where the money went.**

Many people in Lagos earn into one account and spend through three: a salary account at GTBank, OPay for daily POS, Kuda for transfers. No single app sees all of them. The statements do, but every bank exports a different layout, PDF tables break across pages, and a line like `POS - BARCELOS LEKKI PHASE 1` means nothing to a budgeting tool built around card merchant codes from another country.

VenaNow reads the statement itself. Upload a PDF, CSV or Excel export and it returns categorised transactions sorted into budget envelopes, a check against the bank's own printed totals, recurring payments, a 0 to 100 financial health score and a 30 day cash flow forecast.

![VenaNow pipeline output on a sample GTBank statement](docs/screenshots/pipeline-output.png)

*Real output from the pipeline on the synthetic GTBank sample: 211 transactions in 0.21 seconds. The gray bar is spending the classifier was not confident about, shown rather than hidden.*

---

## How it works

```
statement (PDF / CSV / Excel)
  -> ingestion   bank-specific column mapping into one standard table
  -> cleaning    noise rows removed, amounts normalised, duplicates dropped
  -> classifier  rules first, ML only when it is confident
  -> recurring   subscriptions and repeat transfers detected
  -> envelopes   which budget each line comes out of (food delivery, rent pot, trading...)
  -> reconcile   parsed debits and credits checked against the totals the bank printed
  -> analytics   health score, cash flow forecast, recommendations
```

A live budget dashboard reads the results straight from the database: spending against each envelope, gaps ranked by naira, goals, a review queue for uncertain lines and a reconciliation table per statement.

## The hard parts

**Every bank exports differently.** Seven bank profiles are mapped today: GTBank, Zenith, UBA, Access, First Bank, OPay and Kuda. The sniffer scores a statement's headers against each profile and only accepts a match on two or more columns; anything weaker falls back to generic column detection rather than forcing a wrong mapping. Nigerian bank PDFs often put account details above the transaction table, so the parser scans every row for the real header instead of trusting the first one. If table extraction fails it tries text parsing, and if that fails too it tells the user to export a CSV rather than guessing.

**The same statement gets uploaded twice.** People upload overlapping months. Every transaction gets a SHA-256 fingerprint of date, amount and description, and that column is unique in Postgres, so a re-upload cannot double count spending. A second pass catches near duplicates on date, amount and the first 40 characters of the description.

**The merchants are local.** The rules are written for Lagos: EKEDC and IKEDC for power, LAWMA for waste, DStv and GOtv, Cowrywise and PiggyVest as investments, and Bolt the ride, not Bolt in a bank name.

**Categories are not budgets.** "Food" tells you what kind of spending a line is; a budget needs to know which envelope it comes out of. Groceries and food delivery are both food, but only one is the habit worth capping. So classification stays broad, and a second stage assigns envelopes in a fixed order: personal rules first (names of people, kept out of git in `config/envelopes.local.json` or the `envelope_rules` table), then the account holder's own name (two name tokens is a transfer between your own accounts, the surname alone is family), then built-in Lagos merchant rules, then amount rules for unnamed transfers. Every envelope keeps its source and confidence, and anything under 0.6 goes to a review queue rather than being presented as fact.

**A statement should prove itself.** First Bank prints its total debits and credits on page one. The pipeline reads them and checks the parsed lines add up to the kobo; a mismatch is a warning on the upload, not a silent error.

## Decisions, and what I rejected

**Rules before machine learning.** There is no public labelled dataset of Nigerian transactions, and a model trained on foreign data would not know what LAWMA is. Rules give a working baseline today and produce the labels a model can learn from later. A TF-IDF and logistic regression stage is built in, but it only overrides a rule when its confidence is above 0.65.

**Confidence is kept, not hidden.** A rule match scores 0.95. An unmatched credit becomes income at 0.70 and an unmatched debit becomes miscellaneous at 0.50. The score travels with every transaction so the interface can ask the user about the uncertain ones instead of presenting a guess as fact.

**Specific before generic.** Rules are first match wins, so order is a design decision. Named providers (Spectranet, EKEDC) are checked before generic words like "subscription". Testing showed why: see below.

**Money in the database is exact.** Amounts are `NUMERIC(18,2)` in Postgres, never a float column.

## What real First Bank statements found

Running two months of real First Bank PDFs through the pipeline found four bugs the synthetic samples never would:

- The account summary box (`Pending Debit:`, `Available Balance:`) was taken as the column header row, so no amounts were found and ingestion failed. A header row must now include a date column.
- Any PDF line containing the word "total" was skipped as a summary row, which silently dropped real purchases such as `POS TOTAL ENERGIES`. Only rows without a date are treated as summaries now.
- Balances like `123,956.00` came through as empty, because pandas 3 reports text columns as `str`, not `object`, and the check that sent them through the naira parser never fired.
- Same-day identical charges (two ₦10.75 transfer fees) could be merged by the near-duplicate pass. The running balance is now part of the fingerprint, which keeps both while still catching a re-uploaded statement.

After the fixes, 236 transactions across both months load with debits and credits matching the bank's printed totals exactly.

## What testing found

The suite has 83 tests across ingestion and classification. Running it surfaced two real bugs, both now fixed:

- `POS TOTAL ENERGIES FILLING STATION` was classed as miscellaneous. The rules knew "Total Oil" but not the 2022 TotalEnergies rebrand.
- `SPECTRANET INTERNET SUBSCRIPTION` was classed as a subscription, not a utility, because the generic word "subscription" matched before the provider name was ever checked. Utilities now run first.

Result: **114 of 114 passing** (31 added for First Bank, envelopes and the ingestion fixes).

## Where it stops

Stated plainly, so nobody has to guess what is finished:

| Area | Status |
|---|---|
| Statement upload, background processing, job status, history, manual entries | Working |
| First Bank PDFs and CSVs, budget envelopes, reconciliation against stated totals | Working, tested on two months of real statements |
| Live budget dashboard over the database | Working; reads Supabase directly, not through the API |
| Health score, forecaster, recommender engines | Built and tested, not yet wired to the database |
| `/dashboard`, `/recommendations`, `/health-score` endpoints | Return placeholder responses until that wiring is done |
| Cash flow forecaster | Gives wrong results on the sample: it projects a positive month-end balance of about ₦935k while expenses exceed income and the balance is already negative. Needs fixing before it is shown to users |
| ML classifier | Built, but no trained model ships, so classification runs on rules alone |
| Coverage | About 1 in 4 sample transactions still land in miscellaneous (51 of 211 on GTBank, 6 of 24 on OPay). On real First Bank statements the broad categories leave 44% of debits as miscellaneous, almost all of it bank charges, which have no broad category; the envelope stage files every one of them, and only 46 of 236 lines (19%) need review, mostly unnamed transfers. |
| Data | Sample statements are synthetic (`sample_data/generate_sample.py`, seed 42). Not yet validated on real statements at volume. |
| Before production | Amounts are floats inside pandas and should move to exact decimals. CORS allows every origin. The global error handler returns raw exception text to the client. All three need closing before real users. |

---

## Run it

```bash
pip install -r requirements.txt
cp .env.example .env
docker-compose up -d db
uvicorn api.main:app --reload --port 8000
python -m pytest tests -q
```

Run the pipeline on a sample statement without the API:

```python
from pipeline.processor import run_pipeline, result_to_dict
result = result_to_dict(run_pipeline("sample_data/sample_statement_gtbank.csv"))
print(result["summary"], result["category_spend"])
```

The upload endpoint requires a Supabase login token (the user ID comes from the token, not a form field), so set the Supabase keys in `.env` before calling it. Interactive API docs are at `http://localhost:8000/api/docs`:

![VenaNow API endpoints](docs/screenshots/api-docs.png)

## Load statements into the database

Apply the migrations in `models/migrations/` in order, then:

```bash
python -m scripts.load_statements --email you@example.com \
    --rules config/envelopes.local.json statements/*.pdf > load.sql
```

This prints SQL to review or paste into the Supabase SQL editor; add `--execute` with `DATABASE_URL` set to run it directly. Re-running is safe: lines are keyed by fingerprint and a statement already loaded is skipped. Copy `config/envelopes.example.json` to `config/envelopes.local.json` for personal rules.

## Security notes

Migration 002 fixes row level security: the original policies compared `auth.uid()` with `user_id`, but `user_id` points at `public.users.id`, so no signed-in user could ever see their own rows. Migration 004 closes a worse gap: two original views ran with the owner's rights and bypassed row level security, so anyone with the public API key could read every user's figures through them. Both views now obey the caller's access and no personal table is readable before sign-in.

## Project layout

```
pipeline/    ingestion, cleaner, classifier, recurring, processor
pipeline/envelopes.py  budget envelopes: catalogue, rules, holder detection
scripts/     load_statements: pipeline to database
config/      envelopes.example.json (personal rules template)
analytics/   health_score, forecaster, recommender
api/         FastAPI app, routes, Supabase auth
models/      PostgreSQL schema and migrations (002 envelopes, 003 old policy cleanup, 004 security)
utils/       naira parsing, bank profiles, logging
tests/       ingestion and classifier tests
sample_data/ synthetic GTBank, OPay and First Bank statements, plus the generator
```

## Stack

Python, pandas, pdfplumber, scikit-learn, FastAPI, PostgreSQL on Supabase, Docker.
