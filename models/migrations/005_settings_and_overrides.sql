-- ============================================================
-- 005: Customisable settings, custom categories, recategorize
-- ============================================================
-- Everything a person sets up once: rent (amount, how often, paid from where),
-- pay day, currency, the size below which a transfer counts as transport,
-- the windfall split, and their own categories. Plus the recategorize flow:
-- change one line, or every similar line now and in future (a rule), with a
-- history of every change.

-- ── Settings ─────────────────────────────────────────────────────────────────
ALTER TABLE user_settings
    ADD COLUMN IF NOT EXISTS currency              VARCHAR(3)    NOT NULL DEFAULT 'NGN',
    ADD COLUMN IF NOT EXISTS pay_day               SMALLINT      CHECK (pay_day BETWEEN 1 AND 31),
    ADD COLUMN IF NOT EXISTS rent_amount           NUMERIC(18,2) CHECK (rent_amount >= 0),
    ADD COLUMN IF NOT EXISTS rent_frequency        VARCHAR(10)   NOT NULL DEFAULT 'none'
        CHECK (rent_frequency IN ('none','monthly','quarterly','biannual','yearly')),
    ADD COLUMN IF NOT EXISTS rent_paid_from        VARCHAR(10)   NOT NULL DEFAULT 'account'
        CHECK (rent_paid_from IN ('account','savings')),
    ADD COLUMN IF NOT EXISTS rent_next_due         DATE,
    ADD COLUMN IF NOT EXISTS small_transfer_limit  NUMERIC(18,2) NOT NULL DEFAULT 10000,
    ADD COLUMN IF NOT EXISTS windfall_goal_pct     SMALLINT      NOT NULL DEFAULT 50,
    ADD COLUMN IF NOT EXISTS windfall_invest_pct   SMALLINT      NOT NULL DEFAULT 30,
    ADD COLUMN IF NOT EXISTS windfall_trading_pct  SMALLINT      NOT NULL DEFAULT 10,
    ADD COLUMN IF NOT EXISTS windfall_fun_pct      SMALLINT      NOT NULL DEFAULT 10,
    ADD COLUMN IF NOT EXISTS onboarded             BOOLEAN       NOT NULL DEFAULT FALSE;

-- Rent as a monthly figure, whatever the cycle
CREATE FUNCTION public.monthly_rent(amount NUMERIC, frequency TEXT)
RETURNS NUMERIC LANGUAGE sql IMMUTABLE AS $$
    SELECT ROUND(COALESCE(amount, 0) / CASE frequency
        WHEN 'monthly' THEN 1 WHEN 'quarterly' THEN 3 WHEN 'biannual' THEN 6 WHEN 'yearly' THEN 12
        ELSE NULL END, 2)
$$;

-- Keep the rent envelope's target in step with the rent settings
CREATE FUNCTION public.sync_rent_budget()
RETURNS trigger LANGUAGE plpgsql SECURITY INVOKER SET search_path = public AS $$
DECLARE m NUMERIC := public.monthly_rent(NEW.rent_amount, NEW.rent_frequency);
BEGIN
    IF m IS NULL THEN
        RETURN NEW;
    END IF;
    INSERT INTO envelope_budgets (user_id, envelope, monthly_amount, note)
    VALUES (NEW.user_id, 'rent', m, 'From rent settings')
    ON CONFLICT (user_id, envelope, effective_from)
    DO UPDATE SET monthly_amount = EXCLUDED.monthly_amount, note = EXCLUDED.note;
    RETURN NEW;
END $$;
CREATE TRIGGER user_settings_rent_sync
    AFTER INSERT OR UPDATE OF rent_amount, rent_frequency ON user_settings
    FOR EACH ROW EXECUTE FUNCTION public.sync_rent_budget();

-- ── Custom categories ────────────────────────────────────────────────────────
-- System envelopes have no owner; a person's own categories carry their id.
ALTER TABLE envelopes ADD COLUMN IF NOT EXISTS owner_id UUID REFERENCES users(id) ON DELETE CASCADE;
CREATE POLICY envelopes_visible ON envelopes AS RESTRICTIVE FOR SELECT
    USING (owner_id IS NULL OR owner_id IN (SELECT public.my_user_ids()));
CREATE POLICY envelopes_own_insert ON envelopes FOR INSERT
    WITH CHECK (owner_id IN (SELECT public.my_user_ids()));
CREATE POLICY envelopes_own_update ON envelopes FOR UPDATE
    USING (owner_id IN (SELECT public.my_user_ids())) WITH CHECK (owner_id IN (SELECT public.my_user_ids()));

CREATE FUNCTION public.create_category(p_name TEXT, p_group TEXT, p_kind TEXT DEFAULT 'spend')
RETURNS TEXT LANGUAGE plpgsql SECURITY INVOKER SET search_path = public AS $$
DECLARE me UUID := (SELECT public.my_user_ids() LIMIT 1);
        s  TEXT := 'c_' || substr(md5(random()::text || clock_timestamp()::text), 1, 10);
BEGIN
    IF me IS NULL THEN RAISE EXCEPTION 'Sign in first'; END IF;
    IF p_group NOT IN ('needs','wants','debt','savings') THEN RAISE EXCEPTION 'Group must be needs, wants, debt or savings'; END IF;
    IF p_kind NOT IN ('spend','save') THEN RAISE EXCEPTION 'Kind must be spend or save'; END IF;
    INSERT INTO envelopes (slug, name, grp, kind, sort, owner_id)
    VALUES (s, left(trim(p_name), 100), p_group, p_kind, 100, me);
    RETURN s;
END $$;

-- ── Override history ─────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS tx_overrides (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    user_id         UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    transaction_id  UUID REFERENCES transactions(id) ON DELETE SET NULL,
    old_envelope    VARCHAR(40),
    new_envelope    VARCHAR(40) NOT NULL REFERENCES envelopes(slug),
    scope           VARCHAR(10) NOT NULL CHECK (scope IN ('one','similar')),
    pattern         TEXT,
    rule_id         UUID REFERENCES envelope_rules(id) ON DELETE SET NULL,
    lines_changed   INTEGER NOT NULL DEFAULT 1,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);
ALTER TABLE tx_overrides ENABLE ROW LEVEL SECURITY;
CREATE POLICY own_rows ON tx_overrides FOR ALL
    USING (user_id IN (SELECT public.my_user_ids())) WITH CHECK (user_id IN (SELECT public.my_user_ids()));

-- Escape text so it can be matched literally inside a regex rule
CREATE FUNCTION public.regex_escape(t TEXT) RETURNS TEXT LANGUAGE sql IMMUTABLE AS $$
    SELECT regexp_replace(t, '([.^$*+?()\[\]{}|\\-])', '\\\1', 'g')
$$;

-- Change the category of one transaction, or of every similar one.
--   p_scope 'one':     this line only; marked 'manual' so later rules leave it alone
--   p_scope 'similar': saves a rule (p_match is plain text, matched case-insensitively
--                      in the narration) and re-tags every matching line of the same
--                      direction, except lines someone changed by hand
CREATE FUNCTION public.recategorize(p_tx UUID, p_envelope TEXT, p_scope TEXT, p_match TEXT DEFAULT NULL)
RETURNS JSON LANGUAGE plpgsql SECURITY INVOKER SET search_path = public AS $$
DECLARE t       transactions%ROWTYPE;
        rule_id UUID;
        pat     TEXT;
        n       INTEGER := 0;
BEGIN
    SELECT * INTO t FROM transactions WHERE id = p_tx;           -- row security limits this to the caller's lines
    IF NOT FOUND THEN RAISE EXCEPTION 'Transaction not found'; END IF;
    IF NOT EXISTS (SELECT 1 FROM envelopes WHERE slug = p_envelope) THEN RAISE EXCEPTION 'Unknown category'; END IF;
    IF p_scope NOT IN ('one','similar') THEN RAISE EXCEPTION 'Scope must be one or similar'; END IF;

    IF p_scope = 'one' THEN
        UPDATE transactions SET envelope = p_envelope, envelope_source = 'manual', envelope_confidence = 1,
               reviewed_at = NOW(), updated_at = NOW()
        WHERE id = p_tx;
        n := 1;
    ELSE
        IF p_match IS NULL OR length(trim(p_match)) < 3 THEN
            RAISE EXCEPTION 'Give at least 3 characters to match similar lines';
        END IF;
        pat := public.regex_escape(trim(p_match));
        INSERT INTO envelope_rules (user_id, envelope, pattern, tx_type, priority, note)
        VALUES (t.user_id, p_envelope, pat, t.tx_type, 10, 'Created when recategorising')
        RETURNING id INTO rule_id;
        UPDATE transactions SET envelope = p_envelope, envelope_source = 'user', envelope_confidence = 0.99,
               reviewed_at = NOW(), updated_at = NOW()
        WHERE user_id = t.user_id AND tx_type = t.tx_type
          AND (id = p_tx OR (COALESCE(raw_description, description) ~* pat AND COALESCE(envelope_source, '') <> 'manual'));
        GET DIAGNOSTICS n = ROW_COUNT;
    END IF;

    INSERT INTO tx_overrides (user_id, transaction_id, old_envelope, new_envelope, scope, pattern, rule_id, lines_changed)
    VALUES (t.user_id, p_tx, t.envelope, p_envelope, p_scope, pat, rule_id, n);
    RETURN json_build_object('lines_changed', n, 'rule_id', rule_id);
END $$;

-- Confirm a line's category without changing it (clears it from the review queue)
CREATE FUNCTION public.confirm_category(p_tx UUID)
RETURNS VOID LANGUAGE sql SECURITY INVOKER SET search_path = public AS $$
    UPDATE transactions SET reviewed_at = NOW() WHERE id = p_tx
$$;

-- ── Sign-up: link an existing profile with the same email ────────────────────
-- The original trigger inserted a new profile on every sign-up; when a profile
-- with that email already existed (data loaded before the person signed up),
-- the unique email made sign-up fail.
CREATE OR REPLACE FUNCTION public.handle_new_user()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = public AS $$
BEGIN
    UPDATE public.users SET auth_id = NEW.id, updated_at = NOW()
    WHERE email = NEW.email AND auth_id IS NULL;
    IF NOT FOUND THEN
        INSERT INTO public.users (id, auth_id, email, full_name, currency, created_at, updated_at)
        VALUES (NEW.id, NEW.id, NEW.email,
                COALESCE(NEW.raw_user_meta_data->>'full_name', split_part(NEW.email, '@', 1)), 'NGN', NOW(), NOW())
        ON CONFLICT (id) DO NOTHING;
    END IF;
    INSERT INTO public.user_settings (user_id, base_salary)
    SELECT id, 0 FROM public.users WHERE auth_id = NEW.id
    ON CONFLICT (user_id) DO NOTHING;
    RETURN NEW;
END $$;
REVOKE EXECUTE ON FUNCTION public.handle_new_user() FROM anon, authenticated, PUBLIC;

-- Signed-in users call these from the app; nobody calls them anonymously
REVOKE EXECUTE ON FUNCTION public.recategorize(UUID, TEXT, TEXT, TEXT), public.confirm_category(UUID),
    public.create_category(TEXT, TEXT, TEXT) FROM anon, PUBLIC;
GRANT EXECUTE ON FUNCTION public.recategorize(UUID, TEXT, TEXT, TEXT), public.confirm_category(UUID),
    public.create_category(TEXT, TEXT, TEXT) TO authenticated;
REVOKE SELECT, INSERT, UPDATE, DELETE ON public.tx_overrides FROM anon;

-- ── Monthly trend view: spending per group and envelope ──────────────────────
CREATE VIEW v_monthly_spend WITH (security_invoker = true) AS
SELECT t.user_id, date_trunc('month', t.tx_date)::date AS month, e.grp, t.envelope, e.name AS envelope_name,
       SUM(t.amount) FILTER (WHERE t.tx_type = 'debit') AS spent, COUNT(*) AS tx_count
FROM transactions t JOIN envelopes e ON e.slug = t.envelope
WHERE e.grp IN ('needs','wants','debt')
GROUP BY 1, 2, 3, 4, 5;
REVOKE SELECT ON v_monthly_spend FROM anon;
