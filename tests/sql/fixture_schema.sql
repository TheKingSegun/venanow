-- Minimal stand-in for the Supabase schema, enough to test migration 007
-- against a plain local PostgreSQL. Not used in production.
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN CREATE ROLE anon NOLOGIN; END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated') THEN CREATE ROLE authenticated NOLOGIN; END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN CREATE ROLE service_role NOLOGIN BYPASSRLS; END IF;
END $$;

-- auth.uid() reads the signed-in user from a setting, as Supabase reads it from the token
CREATE SCHEMA IF NOT EXISTS auth;
CREATE OR REPLACE FUNCTION auth.uid() RETURNS UUID LANGUAGE sql STABLE AS $$
  SELECT NULLIF(current_setting('request.jwt.claim.sub', true), '')::uuid
$$;
GRANT USAGE ON SCHEMA auth TO anon, authenticated, service_role;

CREATE TABLE users (id UUID PRIMARY KEY DEFAULT uuid_generate_v4(), auth_id UUID, email TEXT UNIQUE,
  full_name TEXT, currency VARCHAR(3), created_at TIMESTAMPTZ DEFAULT now(), updated_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE user_settings (user_id UUID PRIMARY KEY REFERENCES users(id), base_salary NUMERIC);

-- Sign-in accounts, as Supabase keeps them, with the original sign-up trigger
CREATE TABLE auth.users (id UUID PRIMARY KEY, email TEXT, email_confirmed_at TIMESTAMPTZ, raw_user_meta_data JSONB);
CREATE FUNCTION public.handle_new_user() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = public AS $$
BEGIN
    UPDATE public.users SET auth_id = NEW.id, updated_at = NOW() WHERE email = NEW.email AND auth_id IS NULL;
    IF NOT FOUND THEN
        INSERT INTO public.users (id, auth_id, email, full_name, currency, created_at, updated_at)
        VALUES (NEW.id, NEW.id, NEW.email, COALESCE(NEW.raw_user_meta_data->>'full_name', split_part(NEW.email, '@', 1)), 'NGN', NOW(), NOW())
        ON CONFLICT (id) DO NOTHING;
    END IF;
    INSERT INTO public.user_settings (user_id, base_salary) SELECT id, 0 FROM public.users WHERE auth_id = NEW.id ON CONFLICT (user_id) DO NOTHING;
    RETURN NEW;
END $$;
CREATE TRIGGER on_auth_user_created AFTER INSERT ON auth.users FOR EACH ROW EXECUTE FUNCTION public.handle_new_user();
CREATE TABLE envelopes (slug VARCHAR(40) PRIMARY KEY, name TEXT, grp TEXT, kind TEXT, sort INT, owner_id UUID);
CREATE TABLE envelope_rules (
  id UUID PRIMARY KEY DEFAULT uuid_generate_v4(), user_id UUID REFERENCES users(id), envelope VARCHAR(40),
  pattern TEXT, tx_type VARCHAR(10), priority INT, note TEXT, min_amount NUMERIC, max_amount NUMERIC,
  created_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE transactions (
  id UUID PRIMARY KEY DEFAULT uuid_generate_v4(), user_id UUID NOT NULL REFERENCES users(id),
  tx_date DATE NOT NULL, description TEXT NOT NULL, raw_description TEXT, amount NUMERIC NOT NULL,
  tx_type VARCHAR(10) NOT NULL, envelope VARCHAR(40), envelope_source VARCHAR(20), envelope_confidence NUMERIC,
  reviewed_at TIMESTAMPTZ, updated_at TIMESTAMPTZ DEFAULT now(), fingerprint VARCHAR(64));
CREATE TABLE tx_overrides (
  id UUID PRIMARY KEY DEFAULT uuid_generate_v4(), user_id UUID NOT NULL REFERENCES users(id),
  transaction_id UUID REFERENCES transactions(id) ON DELETE SET NULL, old_envelope VARCHAR(40),
  new_envelope VARCHAR(40) NOT NULL REFERENCES envelopes(slug), scope VARCHAR(10), pattern TEXT,
  rule_id UUID REFERENCES envelope_rules(id), lines_changed INT, created_at TIMESTAMPTZ DEFAULT now());

CREATE FUNCTION public.my_user_ids() RETURNS SETOF UUID LANGUAGE sql STABLE SECURITY DEFINER SET search_path = public AS $$
  SELECT id FROM public.users WHERE auth_id = auth.uid()
$$;
CREATE FUNCTION public.regex_escape(t TEXT) RETURNS TEXT LANGUAGE sql IMMUTABLE AS $$
  SELECT regexp_replace(t, '([.^$*+?()\[\]{}|\\-])', '\\\1', 'g')
$$;
-- Placeholders that 007 replaces
CREATE FUNCTION public.recategorize(p_tx UUID, p_envelope TEXT, p_scope TEXT, p_match TEXT DEFAULT NULL)
RETURNS JSON LANGUAGE sql AS $$ SELECT NULL::json $$;
CREATE FUNCTION public.confirm_category(p_tx UUID) RETURNS VOID LANGUAGE sql AS $$ SELECT $$;

ALTER TABLE transactions ENABLE ROW LEVEL SECURITY;
ALTER TABLE envelope_rules ENABLE ROW LEVEL SECURITY;
ALTER TABLE tx_overrides ENABLE ROW LEVEL SECURITY;
CREATE POLICY own_rows ON transactions FOR ALL USING (user_id IN (SELECT public.my_user_ids()))
  WITH CHECK (user_id IN (SELECT public.my_user_ids()));
CREATE POLICY own_rows ON envelope_rules FOR ALL USING (user_id IN (SELECT public.my_user_ids()))
  WITH CHECK (user_id IN (SELECT public.my_user_ids()));
CREATE POLICY own_rows ON tx_overrides FOR ALL USING (user_id IN (SELECT public.my_user_ids()))
  WITH CHECK (user_id IN (SELECT public.my_user_ids()));
GRANT USAGE ON SCHEMA public TO authenticated, service_role;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO authenticated, service_role;

INSERT INTO envelopes (slug, name, grp, kind, sort) VALUES
  ('transport','Transport and vendors','needs','spend',1), ('transfers_people','Random transfers','wants','spend',2),
  ('family_support','Family support','needs','spend',3), ('groceries','Groceries','needs','spend',4),
  ('food_delivery','Food delivery','wants','spend',5), ('one_offs','Random one-offs','wants','spend',6),
  ('giving','Giving','needs','spend',7), ('other_income','Gifts and repayments','income','income',8),
  ('refund','Refund','income','income',9), ('fun','Fun','wants','spend',10);
