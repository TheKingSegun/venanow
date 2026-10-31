-- ============================================================
-- 002: Budget envelopes, reconciliation and reporting views
-- ============================================================
-- Adds the layer between "what kind of spending is this" (categories) and
-- "which budget does it come out of" (envelopes), plus everything a budget
-- dashboard needs: monthly targets, personal settings, personal rules, the
-- bank's stated totals for reconciliation, and views that aggregate by month.
--
-- Also fixes row level security: policies compared auth.uid() to user_id,
-- but user_id points at public.users.id, not the auth id. The helper below
-- maps the signed-in auth user to their public.users rows.

-- ── Helper: the app user ids that belong to the signed-in auth user ─────────
CREATE FUNCTION public.my_user_ids()
RETURNS SETOF uuid
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = public
AS $$ SELECT id FROM public.users WHERE auth_id = auth.uid() $$;

-- ── Broad categories (seed was never applied on this project) ────────────────
INSERT INTO categories (name, slug, icon, color, is_income) VALUES
    ('Food & Dining',      'food',          '🍔', '#e07000', FALSE),
    ('Transport',          'transport',     '🚗', '#1a3f8f', FALSE),
    ('Rent',               'rent',          '🏠', '#c0430a', FALSE),
    ('Utilities',          'utilities',     '💡', '#6a1a8f', FALSE),
    ('Subscriptions',      'subscriptions', '📱', '#8f1a4e', FALSE),
    ('Transfers',          'transfers',     '↔',  '#888888', FALSE),
    ('Business',           'business',      '💼', '#1a6b47', FALSE),
    ('Miscellaneous',      'miscellaneous', '•',  '#aaaaaa', FALSE),
    ('Salary / Income',    'income',        '💰', '#1a6b47', TRUE),
    ('Freelance / Side',   'freelance',     '⚡', '#0f4a2e', TRUE),
    ('Investment Return',  'investment',    '📈', '#1a3f8f', TRUE)
ON CONFLICT (slug) DO NOTHING;

-- ── Envelopes (system catalogue, mirrors pipeline/envelopes.py) ──────────────
CREATE TABLE IF NOT EXISTS envelopes (
    slug   VARCHAR(40) PRIMARY KEY,
    name   VARCHAR(100) NOT NULL,
    grp    VARCHAR(20)  NOT NULL CHECK (grp IN ('needs','wants','debt','savings','transfer','work','income','pass_through')),
    kind   VARCHAR(10)  NOT NULL CHECK (kind IN ('spend','save','none','income')),
    sort   INTEGER      NOT NULL DEFAULT 0
);
ALTER TABLE envelopes ENABLE ROW LEVEL SECURITY;
CREATE POLICY envelopes_public_read ON envelopes FOR SELECT USING (true);

INSERT INTO envelopes (slug, name, grp, kind, sort) VALUES
    ('rent','Rent','needs','save',0),
    ('groceries','Groceries','needs','spend',1),
    ('eating_out','Eating out','needs','spend',2),
    ('family_support','Family support','needs','spend',3),
    ('transport','Transport and vendors','needs','spend',4),
    ('data_airtime','Data and airtime','needs','spend',5),
    ('utilities','Utilities','needs','spend',6),
    ('bank_fees','Bank fees','needs','spend',7),
    ('giving','Giving','needs','spend',8),
    ('food_delivery','Food delivery','wants','spend',9),
    ('transfers_people','Random transfers','wants','spend',10),
    ('subscriptions','Subscriptions','wants','spend',11),
    ('app_store','App store purchases','wants','spend',12),
    ('fun','Fun: gym, shopping, events','wants','spend',13),
    ('one_offs','Random one-offs','wants','spend',14),
    ('trading','Trading / prop firm','wants','spend',15),
    ('loan_repayment','Loan repayment','debt','spend',16),
    ('savings','Savings and investments','savings','save',17),
    ('own_transfer_out','To own account','transfer','none',18),
    ('own_transfer_in','From own account','transfer','none',19),
    ('work_travel','Work travel (claimable)','work','none',20),
    ('pass_through','Pass-through','pass_through','none',21),
    ('salary','Salary','income','income',22),
    ('reimbursement','Employer reimbursement','income','income',23),
    ('refund','Refund','income','income',24),
    ('other_income','Gifts and repayments','income','income',25)
ON CONFLICT (slug) DO NOTHING;

-- ── Transactions: envelope assignment and review state ───────────────────────
ALTER TABLE transactions
    ADD COLUMN IF NOT EXISTS envelope            VARCHAR(40) REFERENCES envelopes(slug),
    ADD COLUMN IF NOT EXISTS envelope_source     VARCHAR(20),     -- rule, holder, amount, category, user
    ADD COLUMN IF NOT EXISTS envelope_confidence NUMERIC(5,4),
    ADD COLUMN IF NOT EXISTS reviewed_at         TIMESTAMPTZ,      -- set when a person confirms the envelope
    ADD COLUMN IF NOT EXISTS statement_line      INTEGER;          -- order within the statement, for closing balances
CREATE INDEX IF NOT EXISTS idx_tx_envelope ON transactions(user_id, envelope, tx_date);

-- ── Statement uploads: the bank's own totals, for reconciliation ─────────────
ALTER TABLE statement_uploads
    ADD COLUMN IF NOT EXISTS stated_debit     NUMERIC(18,2),
    ADD COLUMN IF NOT EXISTS stated_credit    NUMERIC(18,2),
    ADD COLUMN IF NOT EXISTS parsed_debit     NUMERIC(18,2),
    ADD COLUMN IF NOT EXISTS parsed_credit    NUMERIC(18,2),
    ADD COLUMN IF NOT EXISTS opening_balance  NUMERIC(18,2),
    ADD COLUMN IF NOT EXISTS closing_balance  NUMERIC(18,2),
    ADD COLUMN IF NOT EXISTS reconciled       BOOLEAN;

-- ── Monthly envelope targets ─────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS envelope_budgets (
    id             UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    user_id        UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    envelope       VARCHAR(40) NOT NULL REFERENCES envelopes(slug),
    monthly_amount NUMERIC(18,2) NOT NULL CHECK (monthly_amount >= 0),
    effective_from DATE NOT NULL DEFAULT DATE '2000-01-01',   -- a new row from a later month changes the target from then on
    note           TEXT,
    created_at     TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (user_id, envelope, effective_from)
);

-- ── Personal settings ────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS user_settings (
    user_id        UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    base_salary    NUMERIC(18,2) NOT NULL,           -- normal monthly take-home, to separate bonuses
    balance_floor  NUMERIC(18,2) NOT NULL DEFAULT 0, -- spending account should not go below this
    holder_name    VARCHAR(255),                     -- as printed on statements, for own-account detection
    surname        VARCHAR(100),
    updated_at     TIMESTAMPTZ DEFAULT NOW()
);

-- ── Personal envelope rules (names of people, one-off merchants) ─────────────
CREATE TABLE IF NOT EXISTS envelope_rules (
    id          UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    user_id     UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    envelope    VARCHAR(40) NOT NULL REFERENCES envelopes(slug),
    pattern     TEXT NOT NULL,          -- case-insensitive regex on the narration
    tx_type     VARCHAR(10) CHECK (tx_type IN ('debit','credit')),
    min_amount  NUMERIC(18,2),
    max_amount  NUMERIC(18,2),
    priority    INTEGER NOT NULL DEFAULT 100,
    note        TEXT,
    created_at  TIMESTAMPTZ DEFAULT NOW()
);

-- Goals get a type so the dashboard can tell the rent pot from the house fund
ALTER TABLE goals ADD COLUMN IF NOT EXISTS goal_type VARCHAR(30);   -- rent_pot, emergency_fund, house, other

-- ── Row level security, corrected ────────────────────────────────────────────
-- New permissive policies sit beside the earlier ones; Postgres ORs permissive
-- policies, so access now works. The earlier policies never match and are
-- dropped separately in 003_drop_old_policies.sql.
ALTER TABLE envelope_budgets ENABLE ROW LEVEL SECURITY;
ALTER TABLE user_settings    ENABLE ROW LEVEL SECURITY;
ALTER TABLE envelope_rules   ENABLE ROW LEVEL SECURITY;

CREATE POLICY own_rows ON bank_accounts FOR ALL USING (user_id IN (SELECT public.my_user_ids())) WITH CHECK (user_id IN (SELECT public.my_user_ids()));
CREATE POLICY own_rows ON statement_uploads FOR ALL USING (user_id IN (SELECT public.my_user_ids())) WITH CHECK (user_id IN (SELECT public.my_user_ids()));
CREATE POLICY own_rows ON transactions FOR ALL USING (user_id IN (SELECT public.my_user_ids())) WITH CHECK (user_id IN (SELECT public.my_user_ids()));
CREATE POLICY own_rows ON budgets FOR ALL USING (user_id IN (SELECT public.my_user_ids())) WITH CHECK (user_id IN (SELECT public.my_user_ids()));
CREATE POLICY own_rows ON goals FOR ALL USING (user_id IN (SELECT public.my_user_ids())) WITH CHECK (user_id IN (SELECT public.my_user_ids()));
CREATE POLICY own_rows ON recommendations FOR ALL USING (user_id IN (SELECT public.my_user_ids())) WITH CHECK (user_id IN (SELECT public.my_user_ids()));
CREATE POLICY own_rows ON financial_health_snapshots FOR ALL USING (user_id IN (SELECT public.my_user_ids())) WITH CHECK (user_id IN (SELECT public.my_user_ids()));
CREATE POLICY own_rows ON envelope_budgets FOR ALL USING (user_id IN (SELECT public.my_user_ids())) WITH CHECK (user_id IN (SELECT public.my_user_ids()));
CREATE POLICY own_rows ON user_settings FOR ALL USING (user_id IN (SELECT public.my_user_ids())) WITH CHECK (user_id IN (SELECT public.my_user_ids()));
CREATE POLICY own_rows ON envelope_rules FOR ALL USING (user_id IN (SELECT public.my_user_ids())) WITH CHECK (user_id IN (SELECT public.my_user_ids()));
CREATE POLICY own_profile ON users FOR ALL USING (auth_id = auth.uid()) WITH CHECK (auth_id = auth.uid());

-- ── Reporting views (security_invoker: they obey the caller's row access) ────

-- One row per user, month and envelope with money out and money in
CREATE VIEW v_envelope_month WITH (security_invoker = true) AS
SELECT
    t.user_id,
    date_trunc('month', t.tx_date)::date            AS month,
    t.envelope,
    e.name                                           AS envelope_name,
    e.grp,
    e.kind,
    SUM(CASE WHEN t.tx_type = 'debit'  THEN t.amount ELSE 0 END) AS money_out,
    SUM(CASE WHEN t.tx_type = 'credit' THEN t.amount ELSE 0 END) AS money_in,
    COUNT(*)                                         AS tx_count
FROM transactions t
JOIN envelopes e ON e.slug = t.envelope
GROUP BY 1, 2, 3, 4, 5, 6;

-- The target in force for each user, envelope and month
CREATE VIEW v_budget_in_force WITH (security_invoker = true) AS
SELECT DISTINCT ON (b.user_id, b.envelope, m.month)
    b.user_id, b.envelope, m.month, b.monthly_amount
FROM envelope_budgets b
JOIN (SELECT DISTINCT user_id, date_trunc('month', tx_date)::date AS month FROM transactions) m
  ON m.user_id = b.user_id AND b.effective_from <= m.month
ORDER BY b.user_id, b.envelope, m.month, b.effective_from DESC;

-- Budget against actual for every budgeted envelope and every envelope with spend
CREATE VIEW v_budget_vs_actual WITH (security_invoker = true) AS
SELECT
    COALESCE(a.user_id, b.user_id)   AS user_id,
    COALESCE(a.month, b.month)       AS month,
    e.slug                           AS envelope,
    e.name                           AS envelope_name,
    e.grp, e.kind, e.sort,
    COALESCE(b.monthly_amount, 0)    AS target,
    COALESCE(a.money_out, 0)         AS actual,
    COALESCE(a.tx_count, 0)          AS tx_count,
    b.monthly_amount IS NOT NULL     AS has_budget
FROM v_envelope_month a
FULL JOIN v_budget_in_force b
  ON b.user_id = a.user_id AND b.envelope = a.envelope AND b.month = a.month
JOIN envelopes e ON e.slug = COALESCE(a.envelope, b.envelope)
WHERE e.kind IN ('spend', 'save');

-- Lowest and closing balance per account and month
CREATE VIEW v_balance_month WITH (security_invoker = true) AS
SELECT
    t.user_id, t.account_id,
    date_trunc('month', t.tx_date)::date AS month,
    MIN(t.balance)                        AS min_balance,
    (ARRAY_AGG(t.balance ORDER BY t.tx_date DESC, t.statement_line DESC NULLS LAST))[1] AS closing_balance
FROM transactions t
WHERE t.balance IS NOT NULL
GROUP BY 1, 2, 3;
