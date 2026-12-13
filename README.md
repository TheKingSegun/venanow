# VenaNow

**Turn a Nigerian bank statement into a clear picture of where the money went.**

Many people in Lagos earn into one account and spend through three: a salary account at GTBank, OPay for daily POS, Kuda for transfers. No single app sees all of them. The statements do, but every bank exports a different layout, PDF tables break across pages, and a line like `POS - BARCELOS LEKKI PHASE 1` means nothing to a budgeting tool built around card merchant codes from another country.

VenaNow reads the statement itself. Upload a PDF, CSV or Excel export, or take a photo of a printed statement, and it returns categorised transactions sorted into budget envelopes and a check against the bank's own printed totals. The web app then shows spending month by month against a plan you set, flags what needs attention, and lets you change any line's category once or for every similar line from then on.

![VenaNow pipeline output on a sample GTBank statement](docs/screenshots/pipeline-output.png)

*Real output from the pipeline on the synthetic GTBank sample: 211 transactions in 0.21 seconds. The gray bar is spending the classifier was not confident about, shown rather than hidden.*

---

## How it works

```
statement (PDF / CSV / Excel / scan / photo)
  -> scanning    Tesseract on scanned pages and photos, a cleaned-image retry, then Claude vision if both fail
  -> ingestion   bank-specific column mapping into one standard table
  -> cleaning    noise rows removed, amounts normalised, duplicates dropped
  -> classifier  rules first, ML only when it is confident
  -> recurring   subscriptions and repeat transfers detected
  -> envelopes   which budget each line comes out of (food delivery, rent pot, trading...)
  -> reconcile   parsed debits and credits checked against the totals the bank printed
  -> analytics   health score, cash flow forecast, recommendations
```

The web app (`web/`) reads the results straight from Supabase under row level security with the person's own sign-in:

- **Overview**: the month in one sentence, a spending trend line per month (total against plan, needs, wants and debt, or up to five chosen categories), flags, where the money went against each target, and goals.
- **Review**: lines the pipeline was unsure about. Keep the suggestion, or change it.
- **Change category**: for any line, choose "Just this one" or "All similar lines, now and in future". The second saves a rule, re-tags matching past lines (except ones set by hand) and is applied first to every later statement.
- **Budgets**: a monthly target per category. A change applies from the chosen month on; earlier months keep their old target.
- **Settings**: take-home pay, pay day, balance floor, currency, rent (amount, how often, paid from the account or from savings, next due date), name as printed on statements, the small-transfer threshold, the bonus split, custom categories, saved rules and goals.

![Overview: the month in one sentence and spending per month against plan](docs/screenshots/web-overview.png)

![Changing a category for one line or for every similar line](docs/screenshots/web-recategorise.png)

*Synthetic data.*

**Investments** track savings and money market plans, Nigerian shares, dollar assets (Risevest, Bamboo, US shares) and T-bills, bonds and deposits:

- Value and gain or loss per holding against what you put in. Shares use the latest NGX price; dollar assets use today's USD/NGN rate, so a dollar gain can still be a naira loss when the naira strengthens. T-bills and savings accrue interest between the values you enter.
- Money sent to a holding is found in your bank statements by its narration (for example COWRYWISE), so contributions do not need typing in. Balances can also be read from a screenshot of the investment app; you confirm each number before it is saved.
- Net worth by month (cash at month end plus investments), then a projection 1, 3 or 5 years out. It uses the middle month of your last six for how much you keep after spending, the share of that you invest, and a return per asset type. It takes yearly rent out of savings on its due date, shows a likely range (saving 20% less or more, returns 4 points lower or higher), and can show figures in today's money after inflation. Every assumption can be changed.

Default assumptions: 364-day T-bill 17.75% (9 Dec 2026 auction), inflation 14.06% (October 2026, CBN), money market 16%, NGX shares 15%, dollar assets 7% in dollars plus an 8% yearly fall in the naira.

Flags cover spending over plan or over regular pay, categories over target or with no target, month-on-month spikes, the balance falling below the floor, the rent pot falling behind the due date, lines needing review and statements that do not add up.

## The hard parts

**Every bank exports differently.** Seven bank profiles are mapped today: GTBank, Zenith, UBA, Access, First Bank, OPay and Kuda. The sniffer scores a statement's headers against each profile and only accepts a match on two or more columns; anything weaker falls back to generic column detection rather than forcing a wrong mapping. Nigerian bank PDFs often put account details above the transaction table, so the parser scans every row for the real header instead of trusting the first one. If table extraction fails it tries text parsing, and if that fails too it tells the user to export a CSV rather than guessing.

**The same statement gets uploaded twice.** People upload overlapping months. Every transaction gets a SHA-256 fingerprint of date, amount and description, and that column is unique in Postgres, so a re-upload cannot double count spending. A second pass catches near duplicates on date, amount and the first 40 characters of the description.

**The merchants are local.** The rules are written for Lagos: EKEDC and IKEDC for power, LAWMA for waste, DStv and GOtv, Cowrywise and PiggyVest as investments, and Bolt the ride, not Bolt in a bank name.

**Categories are not budgets.** "Food" tells you what kind of spending a line is; a budget needs to know which envelope it comes out of. Groceries and food delivery are both food, but only one is the habit worth capping. So classification stays broad, and a second stage assigns envelopes in a fixed order: personal rules first (names of people, kept out of git in `config/envelopes.local.json` or the `envelope_rules` table), then the account holder's own name (two name tokens is a transfer between your own accounts, the surname alone is family), then built-in Lagos merchant rules, then amount rules for unnamed transfers. Every envelope keeps its source and confidence, and anything under 0.6 goes to a review queue rather than being presented as fact.

**A statement should prove itself.** First Bank prints its total debits and credits on page one. The pipeline reads them and checks the parsed lines add up to the kobo; a mismatch is a warning on the upload, not a silent error.

**Learning from answers.** Every line someone keeps or changes is an example. Narrations are cut into words, with bank plumbing (FIP, MB, REF, bank codes, months) and letter-and-digit reference codes removed, and rarer words weigh more. A new or unchecked line that shares most of its weighted words with earlier answers (weighted overlap of 0.5 or more) follows those answers. Confidence grows with agreement: one matching answer gives at most 0.5 (a suggestion in the review queue), two give 0.75, five give 0.97. A learned category only replaces the original guess when it is surer than that guess, so two answers beat a transfer guessed from its size, but it takes five to overrule a built-in merchant rule. The original guess is kept, so a line goes back to it if the answers change. It all runs in the database (migration 007), after each upload and inside every confirm or change, so one tap in the review queue updates look-alike lines straight away.

On two months of real First Bank statements, replaying the lines in date order and learning only from earlier ones, it made 49 confident guesses and all 49 were right, plus 15 suggestions that were all right. An earlier version matched a Google Play card payment to Glovo because both narrations end in "VICTORIA ISLA"; a line's own distinctive words now count against a match. The honest limit: most unnamed transfers in those two months went to people paid once, so only 8 of 46 uncertain lines had a payee seen before. Learning pays off over more months, not in the first.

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
| Web app: sign-in, upload and photo, review, recategorise, trend lines, flags, budgets, settings | Deployed on Netlify against the live database; uploads wait for the API on Render |
| Learning categories from answers | Working in the database (migration 007); 15 tests against PostgreSQL, checked on real statements |
| Scanned PDFs and photos | Tesseract reads clean scans; a synthetic photo of a real statement reconciled 118 of 118 lines. Harsh photos need the Claude fallback, which needs `ANTHROPIC_API_KEY` |
| Statement upload, background processing, job status | Working; the job store is in memory, so run one API instance |
| First Bank PDFs and CSVs, budget envelopes, reconciliation against stated totals | Working, tested on two months of real statements |
| Live budget dashboard over the database | Working; reads Supabase directly, not through the API |
| Health score, forecaster, recommender engines | Built and tested, not yet wired to the database |
| Old `/dashboard`, `/recommendations`, `/health-score` endpoints | Unmounted: they took a user id without checking who was asking |
| Cash flow forecaster | Gives wrong results on the sample: it projects a positive month-end balance of about ₦935k while expenses exceed income and the balance is already negative. Needs fixing before it is shown to users |
| ML classifier | Built, but no trained model ships, so classification runs on rules alone |
| Coverage | About 1 in 4 sample transactions still land in miscellaneous (51 of 211 on GTBank, 6 of 24 on OPay). On real First Bank statements the broad categories leave 44% of debits as miscellaneous, almost all of it bank charges, which have no broad category; the envelope stage files every one of them, and only 46 of 236 lines (19%) need review, mostly unnamed transfers. |
| Data | Sample statements are synthetic (`sample_data/generate_sample.py`, seed 42). Not yet validated on real statements at volume. |
| Before production | Amounts are floats inside pandas and should move to exact decimals. Transaction fingerprints are unique across all users, so a joint account uploaded by two people would only be stored once. Supabase's free tier pauses after a week without use. |

---

## Run it

```bash
pip install -r requirements.txt
cp .env.example .env
docker-compose up -d db
uvicorn api.main:app --reload --port 8000
python -m pytest tests -q
node --test tests/web/*.mjs
# the learning tests need a throwaway PostgreSQL; they are skipped without it
VENANOW_TEST_PG="host=localhost port=5432 user=postgres" python -m pytest tests/test_learning_sql.py -q
```

Run the pipeline on a sample statement without the API:

```python
from pipeline.processor import run_pipeline, result_to_dict
result = result_to_dict(run_pipeline("sample_data/sample_statement_gtbank.csv"))
print(result["summary"], result["category_spend"])
```

The upload endpoint requires a Supabase login token (the user ID comes from the token, not a form field), so set the Supabase keys in `.env` before calling it. Interactive API docs are at `http://localhost:8000/api/docs`:

![VenaNow API endpoints](docs/screenshots/api-docs.png)

## Deploy

**API (Render).** `render.yaml` is a blueprint: Docker with Tesseract installed, a health check on `/api/ping`. Set `SUPABASE_SERVICE_KEY`, `SUPABASE_JWT_SECRET` (or leave it unset to verify tokens with the project's JWKS), `ALLOWED_ORIGINS` to the web app's address, and optionally `ANTHROPIC_API_KEY` for the photo fallback. The free plan sleeps when idle, so the first upload after a quiet spell takes about a minute.

**Live prices.** The dollar rate comes from open.er-api.com with no key. NGX share prices need a market data provider: set `NGX_PRICE_URL` (with `{symbol}` in it) and `NGX_PRICE_KEY` on the API; until then shares are valued at cost. Reading investment screenshots needs `ANTHROPIC_API_KEY`.

**Web app (Netlify).** Link the repository with base directory `web`. `web/build.sh` writes `config.js` from `VENANOW_SUPABASE_URL`, `VENANOW_SUPABASE_KEY` (the publishable key; the script refuses a secret key) and `VENANOW_API_URL`. In Supabase, add the site address under Authentication, URL configuration, so confirmation and reset links come back to it.

**Google sign-in.** In Google Cloud, create an OAuth client of type Web application, with the site address as an authorised JavaScript origin and `https://<project>.supabase.co/auth/v1/callback` as the authorised redirect URI. Paste its client ID and secret into Supabase under Authentication, Sign In / Providers, Google, and add the site address with `/**` to the redirect URLs. The app reads the project's public auth settings and only shows "Continue with Google" once the provider is on, so nothing breaks before then. For local work, copy `web/config.example.js` to `web/config.js` and serve the folder with any static server.

## Load statements into the database

Apply the migrations in `models/migrations/` in order, then:

```bash
python -m scripts.load_statements --email you@example.com \
    --rules config/envelopes.local.json statements/*.pdf > load.sql
```

This prints SQL to review or paste into the Supabase SQL editor; add `--execute` with `DATABASE_URL` set to run it directly. Re-running is safe: lines are keyed by fingerprint and a statement already loaded is skipped. Copy `config/envelopes.example.json` to `config/envelopes.local.json` for personal rules.

## Security notes

Data loaded before someone signs up is linked to their account only once their email is proven, by the confirmation link or by Google (migration 008). Keep email confirmation switched on: with it off, anyone could sign up with another person's address. The browser only ever holds the publishable key and the person's own sign-in token; every read and write goes through row level security, and recategorising runs as database functions with the caller's rights. The API holds the service key, verifies the Supabase token on every request, filters every query by the caller's own id, and only reads statements. Uploaded files are deleted once read.

Migration 002 fixes row level security: the original policies compared `auth.uid()` with `user_id`, but `user_id` points at `public.users.id`, so no signed-in user could ever see their own rows. Migration 004 closes a worse gap: two original views ran with the owner's rights and bypassed row level security, so anyone with the public API key could read every user's figures through them. Both views now obey the caller's access and no personal table is readable before sign-in.

## Project layout

```
pipeline/    ingestion, cleaner, classifier, recurring, processor
pipeline/envelopes.py  budget envelopes: catalogue, rules, holder detection
scripts/     load_statements: pipeline to database
config/      envelopes.example.json (personal rules template)
analytics/   health_score, forecaster, recommender
pipeline/ocr.py        scanned PDFs and photos: Tesseract, image clean-up, Claude vision fallback
api/         FastAPI: statement upload and job status, Supabase token checks, database writes
web/         the web app: plain HTML, CSS and JavaScript, no build step (calc.js and invest.js hold the money logic)
models/      PostgreSQL schema and migrations (002 envelopes, 003 old policy cleanup, 004 security, 005 settings and recategorise, 006 investments, 007 learning from answers, 008 safe account linking)
utils/       naira parsing, bank profiles, logging
tests/       pipeline, OCR and API tests (pytest); tests/web for the app's money logic (node --test)
sample_data/ synthetic GTBank, OPay and First Bank statements, plus the generator
```

## Stack

Python, pandas, pdfplumber, Tesseract, OpenCV, FastAPI, PostgreSQL on Supabase with row level security, plain JavaScript, Docker, Render, Netlify.
