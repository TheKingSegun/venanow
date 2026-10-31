-- ============================================================
-- 003: Remove the original row level security policies
-- ============================================================
-- The original policies compared auth.uid() to user_id, which points at
-- public.users.id, so they never matched anyone. 002 added working policies
-- beside them. These drops are housekeeping; run them when convenient.

DROP POLICY IF EXISTS users_own_profile         ON users;
DROP POLICY IF EXISTS users_own_accounts        ON bank_accounts;
DROP POLICY IF EXISTS users_own_uploads         ON statement_uploads;
DROP POLICY IF EXISTS users_own_transactions    ON transactions;
DROP POLICY IF EXISTS users_own_budgets         ON budgets;
DROP POLICY IF EXISTS users_own_goals           ON goals;
DROP POLICY IF EXISTS users_own_recommendations ON recommendations;
DROP POLICY IF EXISTS users_own_snapshots       ON financial_health_snapshots;
