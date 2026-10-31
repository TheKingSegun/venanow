-- ============================================================
-- 004: Security hardening
-- ============================================================
-- monthly_summary and category_spend were created without security_invoker,
-- so they ran with the owner's rights and bypassed row level security: anyone
-- holding the public API key could read every user's figures through them.
-- They now obey the caller's row access. Personal tables and the reporting
-- views are also closed to the anonymous role: nothing personal is readable
-- before sign-in, whatever the policies say.

ALTER VIEW public.monthly_summary SET (security_invoker = true);
ALTER VIEW public.category_spend  SET (security_invoker = true);

REVOKE SELECT, INSERT, UPDATE, DELETE ON
    public.users, public.bank_accounts, public.statement_uploads, public.transactions,
    public.budgets, public.goals, public.recommendations, public.financial_health_snapshots,
    public.envelope_budgets, public.user_settings, public.envelope_rules
FROM anon;
REVOKE SELECT ON
    public.monthly_summary, public.category_spend, public.v_envelope_month,
    public.v_budget_in_force, public.v_budget_vs_actual, public.v_balance_month
FROM anon;

REVOKE EXECUTE ON FUNCTION public.my_user_ids() FROM anon, PUBLIC;
GRANT  EXECUTE ON FUNCTION public.my_user_ids() TO authenticated;
