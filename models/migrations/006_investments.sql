-- 006_investments.sql
-- Investment tracking: holdings, their history, and market prices.
-- Additive only: no existing table or policy is changed or dropped.

-- What a person holds
CREATE TABLE IF NOT EXISTS holdings (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id       UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name          VARCHAR(120) NOT NULL,
    kind          VARCHAR(12) NOT NULL CHECK (kind IN ('savings', 'ngx', 'usd', 'fixed')),
    currency      CHAR(3) NOT NULL DEFAULT 'NGN',
    symbol        VARCHAR(20),               -- NGX ticker for shares
    rate_pct      NUMERIC(6, 3),             -- yearly rate for savings and fixed income
    start_date    DATE,
    maturity_date DATE,
    match_text    VARCHAR(80),               -- narration text that marks money sent here in bank statements
    notes         TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS holdings_user ON holdings(user_id);

-- Its history: money in and out, value readings, units bought or sold
CREATE TABLE IF NOT EXISTS holding_entries (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id        UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    holding_id     UUID NOT NULL REFERENCES holdings(id) ON DELETE CASCADE,
    entry_date     DATE NOT NULL,
    kind           VARCHAR(12) NOT NULL CHECK (kind IN ('contribution', 'withdrawal', 'value')),
    amount         NUMERIC(18, 2) NOT NULL CHECK (amount >= 0),
    currency       CHAR(3) NOT NULL DEFAULT 'NGN',
    units          NUMERIC(18, 6),
    fx_rate        NUMERIC(12, 4),           -- naira per dollar on the day, for dollar amounts
    source         VARCHAR(12) NOT NULL DEFAULT 'manual' CHECK (source IN ('manual', 'statement', 'screenshot', 'price')),
    transaction_id UUID REFERENCES transactions(id) ON DELETE SET NULL,
    note           TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS holding_entries_holding ON holding_entries(holding_id, entry_date);

-- Shared market data, written only by the server
CREATE TABLE IF NOT EXISTS price_quotes (
    symbol     VARCHAR(20) NOT NULL,
    quote_date DATE NOT NULL,
    price      NUMERIC(14, 4) NOT NULL,
    currency   CHAR(3) NOT NULL DEFAULT 'NGN',
    source     VARCHAR(40),
    PRIMARY KEY (symbol, quote_date)
);
CREATE TABLE IF NOT EXISTS fx_rates (
    pair      VARCHAR(7) NOT NULL,          -- e.g. USD/NGN
    rate_date DATE NOT NULL,
    rate      NUMERIC(14, 4) NOT NULL,
    source    VARCHAR(40),
    PRIMARY KEY (pair, rate_date)
);

-- Projection assumptions the person has changed
ALTER TABLE user_settings ADD COLUMN IF NOT EXISTS invest_assumptions JSONB;

-- Row level security: own rows only; market data readable by anyone signed in
ALTER TABLE holdings ENABLE ROW LEVEL SECURITY;
ALTER TABLE holding_entries ENABLE ROW LEVEL SECURITY;
ALTER TABLE price_quotes ENABLE ROW LEVEL SECURITY;
ALTER TABLE fx_rates ENABLE ROW LEVEL SECURITY;

CREATE POLICY own_rows ON holdings FOR ALL
    USING (user_id IN (SELECT public.my_user_ids())) WITH CHECK (user_id IN (SELECT public.my_user_ids()));
CREATE POLICY own_rows ON holding_entries FOR ALL
    USING (user_id IN (SELECT public.my_user_ids()))
    WITH CHECK (user_id IN (SELECT public.my_user_ids())
                AND holding_id IN (SELECT id FROM holdings WHERE user_id IN (SELECT public.my_user_ids())));
CREATE POLICY read_market ON price_quotes FOR SELECT TO authenticated USING (true);
CREATE POLICY read_market ON fx_rates FOR SELECT TO authenticated USING (true);

REVOKE ALL ON holdings, holding_entries, price_quotes, fx_rates FROM anon;
GRANT SELECT, INSERT, UPDATE, DELETE ON holdings, holding_entries TO authenticated;
GRANT SELECT ON price_quotes, fx_rates TO authenticated;
