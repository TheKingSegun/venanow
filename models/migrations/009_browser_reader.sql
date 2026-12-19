-- 009: statements are now read in the browser and saved through one function.
--
-- save_statement() stores the upload, its account and its lines in one
--    transaction under the caller's own row level security. A line is skipped
--    when the person already has it: same fingerprint, or the same account, date,
--    amount, direction and running balance (the balance proves it is the same line
--    even if the narration was joined differently by another reader).

-- Fingerprints stay unique across all people (constraint transactions_fingerprint_key);
-- ON CONFLICT DO NOTHING below keeps a clash from failing the whole statement.
CREATE INDEX idx_tx_dedupe ON transactions (user_id, account_id, tx_date, amount, tx_type, balance);

CREATE FUNCTION public.save_statement(p JSONB)
RETURNS JSONB
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public
AS $$
DECLARE
  v_user UUID;
  v_account UUID;
  v_upload UUID;
  v_inserted INT := 0;
  v_total INT := 0;
  v_review INT := 0;
  r JSONB;
  v_bank TEXT := COALESCE(NULLIF(p->>'bank', ''), 'Unknown');
  v_number TEXT := NULLIF(p->>'account_number', '');
BEGIN
  SELECT id INTO v_user FROM users WHERE auth_id = auth.uid();
  IF v_user IS NULL THEN
    RAISE EXCEPTION 'Sign in again: no VenaNow profile for this session.';
  END IF;
  IF jsonb_typeof(p->'rows') <> 'array' OR jsonb_array_length(p->'rows') = 0 THEN
    RAISE EXCEPTION 'No lines to save.';
  END IF;
  IF jsonb_array_length(p->'rows') > 5000 THEN
    RAISE EXCEPTION 'That statement has more than 5,000 lines. Split it into shorter periods.';
  END IF;

  SELECT id INTO v_account FROM bank_accounts
   WHERE user_id = v_user AND bank_name = v_bank
     AND account_number IS NOT DISTINCT FROM v_number
   LIMIT 1;
  IF v_account IS NULL THEN
    INSERT INTO bank_accounts (user_id, bank_name, account_number, account_name, account_type)
    VALUES (v_user, v_bank, v_number, NULLIF(p->>'account_name', ''), 'savings')
    RETURNING id INTO v_account;
  END IF;

  INSERT INTO statement_uploads (user_id, account_id, filename, file_type, file_size_kb, bank_detected,
      period_start, period_end, tx_count, status, processed_at, stated_debit, stated_credit,
      parsed_debit, parsed_credit, opening_balance, closing_balance, reconciled)
  VALUES (v_user, v_account, LEFT(p->>'file_name', 255), LEFT(p->>'file_type', 20), (p->>'size_kb')::INT, v_bank,
      (p->>'period_start')::DATE, (p->>'period_end')::DATE, jsonb_array_length(p->'rows'), 'done', now(),
      (p->>'stated_debit')::NUMERIC, (p->>'stated_credit')::NUMERIC, (p->>'parsed_debit')::NUMERIC,
      (p->>'parsed_credit')::NUMERIC, (p->>'opening_balance')::NUMERIC, (p->>'closing_balance')::NUMERIC,
      (p->>'reconciled')::BOOLEAN)
  RETURNING id INTO v_upload;

  FOR r IN SELECT * FROM jsonb_array_elements(p->'rows') LOOP
    v_total := v_total + 1;
    IF EXISTS (SELECT 1 FROM transactions t WHERE t.user_id = v_user AND t.fingerprint = r->>'fingerprint')
       OR ((r->>'balance') IS NOT NULL AND EXISTS (
            SELECT 1 FROM transactions t
             WHERE t.user_id = v_user AND t.account_id = v_account AND t.tx_date = (r->>'tx_date')::DATE
               AND t.amount = (r->>'amount')::NUMERIC AND t.tx_type = r->>'tx_type'
               AND t.balance = (r->>'balance')::NUMERIC)) THEN
      CONTINUE;
    END IF;
    INSERT INTO transactions (user_id, account_id, upload_id, category_id, tx_date, value_date, description,
        raw_description, amount, tx_type, balance, reference, channel, merchant, bank_detected, classified_by,
        confidence, is_recurring, recurring_group, fingerprint, envelope, envelope_source, envelope_confidence,
        statement_line)
    VALUES (v_user, v_account, v_upload, (SELECT id FROM categories WHERE slug = r->>'category'),
        (r->>'tx_date')::DATE, NULLIF(r->>'value_date', '')::DATE, LEFT(r->>'description', 500),
        LEFT(r->>'raw_desc', 1000), (r->>'amount')::NUMERIC, r->>'tx_type', (r->>'balance')::NUMERIC,
        NULLIF(r->>'reference', ''), r->>'channel', r->>'merchant', r->>'bank', COALESCE(r->>'classified_by', 'rule'),
        (r->>'confidence')::NUMERIC, COALESCE((r->>'is_recurring')::BOOLEAN, FALSE), r->>'recurring_group',
        r->>'fingerprint', r->>'envelope', r->>'envelope_source', (r->>'envelope_confidence')::NUMERIC,
        (r->>'line_no')::INT)
    ON CONFLICT (fingerprint) DO NOTHING;
    IF NOT FOUND THEN CONTINUE; END IF;
    v_inserted := v_inserted + 1;
    IF (r->>'envelope_confidence')::NUMERIC < 0.6 THEN v_review := v_review + 1; END IF;
  END LOOP;

  UPDATE statement_uploads SET tx_count = v_total WHERE id = v_upload;
  RETURN jsonb_build_object('upload_id', v_upload, 'account_id', v_account, 'inserted', v_inserted,
                            'duplicates', v_total - v_inserted, 'needs_review', v_review);
END;
$$;

REVOKE ALL ON FUNCTION public.save_statement(JSONB) FROM PUBLIC, anon;
GRANT EXECUTE ON FUNCTION public.save_statement(JSONB) TO authenticated;
