-- ============================================================
-- 007: Learn categories from corrections
-- ============================================================
-- Every line a person confirms or changes is an example. When a new or
-- unchecked line looks like those examples (same payee or merchant words in
-- the narration), VenaNow follows the person's choice instead of the
-- built-in guess.
--
-- How a line is matched
--   Narrations are cut into words. Bank plumbing (FIP, MB, REF, NIP, bank
--   codes, months) is dropped, and so are reference codes that mix letters
--   and digits. A word seen only once can never match, but it still counts
--   against a match, so a line's own distinctive name matters. Rarer words count
--   for more (inverse document frequency), so "ABUBAKAR ADO" outweighs
--   "SUPERMARKET". Two lines are similar when their weighted overlap
--   (weighted Jaccard) is at least 0.5.
--
-- How sure it is
--   confidence = share of the similar examples that agree
--              x (1 - 0.5 ^ number that agree)
--              x similarity of the closest agreeing example
--   One example gives at most 0.50, two 0.75, three 0.88, five 0.97.
--
-- What it changes
--   * A learned category replaces the original guess only when it is at
--     least 0.6 sure and surer than that guess. So two answers beat a
--     transfer guessed from its size (0.55), three beat a family match by
--     surname (0.75), and five are needed to beat a built-in merchant rule
--     (0.95).
--   * Weaker or conflicting evidence is kept as a suggestion and puts the
--     line in the review queue when it differs from the current category.
--   * Lines set by hand, lines covered by the person's own rules, and lines
--     already checked are never changed.
--   * The original guess is kept (base_*), so if the evidence goes away the
--     line returns to it.
--
-- When it runs
--   After every statement upload (statement-level trigger), and inside
--   recategorize and confirm_category, so one answer updates similar lines
--   straight away.
--
-- Additive: no table, column or row is dropped. Two existing functions
-- (recategorize, confirm_category) are replaced with the same signatures.

-- ── Columns ──────────────────────────────────────────────────────────────────
ALTER TABLE transactions
    ADD COLUMN IF NOT EXISTS base_envelope      VARCHAR(40),
    ADD COLUMN IF NOT EXISTS base_source        VARCHAR(20),
    ADD COLUMN IF NOT EXISTS base_confidence    NUMERIC,
    ADD COLUMN IF NOT EXISTS learned_envelope   VARCHAR(40),
    ADD COLUMN IF NOT EXISTS learned_confidence NUMERIC,
    ADD COLUMN IF NOT EXISTS learned_reason     TEXT;

UPDATE transactions
SET base_envelope = envelope, base_source = envelope_source, base_confidence = envelope_confidence
WHERE base_envelope IS NULL;

-- ── Words in a narration ─────────────────────────────────────────────────────
-- Upper case, letters only, three letters or more, first appearance order.
CREATE OR REPLACE FUNCTION public.narration_tokens(t TEXT)
RETURNS TEXT[] LANGUAGE sql IMMUTABLE PARALLEL SAFE SET search_path = public AS $$
    SELECT COALESCE(array_agg(w ORDER BY pos), '{}')
    FROM (
        SELECT DISTINCT ON (w) w, pos
        FROM (
            -- Pieces between spaces and punctuation. A piece that mixes letters and
            -- digits back and forth (t6617555733i1645, 2MP1GFY5) is a reference
            -- code, not a name, and is skipped whole. Letters before or after a
            -- number (TRIUMPH30, Ref0029) are kept.
            SELECT upper(c.chunk) AS chunk, c.n
            FROM regexp_split_to_table(COALESCE(t, ''), '[^A-Za-z0-9]+') WITH ORDINALITY AS c(chunk, n)
            WHERE c.chunk !~ '[A-Za-z][0-9]+[A-Za-z]' AND c.chunk !~ '[0-9][A-Za-z]+[0-9]'
        ) p
        CROSS JOIN LATERAL regexp_split_to_table(p.chunk, '[^A-Z]+') WITH ORDINALITY AS s(w, k)
        CROSS JOIN LATERAL (SELECT p.n * 100 + s.k AS pos) o
        WHERE length(w) >= 3
          AND w <> ALL (ARRAY[
            -- transfer and card plumbing
            'REF','NONE','NON','NIL','NULL','FIP','CIP','UIP','NIP','NIBSS','FBN','FBNMOBILE','MOBILE','USSD','APP',
            'POS','TRAN','TRANS','TRANSFER','TRANSFERS','TRF','ONB','INWARD','OUTWARD','CPWINWARD','FROM','FRM',
            'FOR','THE','AND','VIA','ONLINE','PAYMENT','PAYMENTS','PURCHASE','WEB','LANG','LAGOS','NGA','NIGERIA',
            'CHARGE','CHARGES','FEE','FEES','LEVY','STAMP','DUTY','TXNS','TRANSACTION','TRANSACTIONS','LTD',
            'LIMITED','PLC','BANK',
            -- bank and wallet names and their short codes
            'OPY','PLP','UBA','ACC','WEM','VMB','MMB','ZIB','GTB','FID','STL','FCM','ECO','STB','KUD','PAL','MNP',
            'KUDA','OPAY','PALMPAY','MONIEPOINT','MONIE','GTBANK','GTCO','ZENITH','ACCESS','FIRST','FIRSTBANK',
            'WEMA','STERLING','FCMB','FIDELITY','STANBIC','ECOBANK','POLARIS','KEYSTONE','UNION','HERITAGE',
            'PROVIDUS','CARBON','PAGA','UNITY','JAIZ','SUNTRUST','TITAN','GLOBUS','PREMIUM','VFD',
            -- months
            'JAN','FEB','MAR','APR','JUN','JUL','AUG','SEP','SEPT','OCT','NOV','DEC','JANUARY','FEBRUARY','MARCH',
            'APRIL','JUNE','JULY','AUGUST','SEPTEMBER','OCTOBER','NOVEMBER','DECEMBER'])
        ORDER BY w, pos
    ) x
$$;

-- ── Predict categories for some lines from labelled ones ────────────────────
-- p_targets: lines to predict. p_train: lines whose category counts as the
-- person's answer. A line never learns from itself. Row level security
-- applies (SECURITY INVOKER), so a signed-in person only ever sees their own.
CREATE OR REPLACE FUNCTION public.predict_envelopes(p_user UUID, p_targets UUID[], p_train UUID[])
RETURNS TABLE (tx_id UUID, envelope TEXT, confidence NUMERIC, agree INT, reason TEXT)
LANGUAGE sql STABLE SECURITY INVOKER SET search_path = public AS $$
WITH lines AS (
    SELECT t.id, t.tx_type, t.envelope, public.narration_tokens(COALESCE(t.raw_description, t.description)) AS tok
    FROM transactions t
    WHERE t.user_id = p_user
),
total AS (SELECT count(*)::numeric AS n FROM lines),
df AS (
    SELECT u.w, count(*)::numeric AS n
    FROM lines l CROSS JOIN LATERAL unnest(l.tok) AS u(w)
    GROUP BY u.w
),
tw AS (       -- weighted words per line. Words seen once never match, but they still
              -- count against a match: GOOGLEPLAY must not look like Glovo just because
              -- both card payments end in VICTORIA ISLA.
    SELECT l.id, l.tx_type, u.w, u.pos, ln(1 + (SELECT n FROM total) / df.n) AS v
    FROM lines l CROSS JOIN LATERAL unnest(l.tok) WITH ORDINALITY AS u(w, pos)
    JOIN df ON df.w = u.w
),
lw AS (SELECT id, sum(v) AS s FROM tw GROUP BY id),
tgt AS (SELECT * FROM tw WHERE tw.id = ANY (p_targets)),
trn AS (
    SELECT tw.*, l.envelope AS env
    FROM tw JOIN lines l ON l.id = tw.id
    WHERE tw.id = ANY (p_train) AND l.envelope IS NOT NULL
),
pairs AS (
    SELECT a.id AS tid, b.id AS rid, b.env, sum(a.v) AS shared
    FROM tgt a JOIN trn b ON b.w = a.w AND b.tx_type = a.tx_type AND b.id <> a.id
    GROUP BY a.id, b.id, b.env
),
sim AS (
    SELECT p.tid, p.rid, p.env, p.shared / NULLIF(x.s + y.s - p.shared, 0) AS sim
    FROM pairs p JOIN lw x ON x.id = p.tid JOIN lw y ON y.id = p.rid
),
votes AS (
    SELECT tid, env, sum(sim) AS vote, count(*) AS n, max(sim) AS best,
           (array_agg(rid ORDER BY sim DESC, rid))[1] AS top_rid
    FROM sim WHERE sim >= 0.5
    GROUP BY tid, env
),
ranked AS (
    SELECT v.*, sum(vote) OVER (PARTITION BY tid) AS total_vote,
           row_number() OVER (PARTITION BY tid ORDER BY vote DESC, n DESC, env) AS rk
    FROM votes v
)
SELECT r.tid,
       r.env::TEXT,
       round(LEAST(0.97, (r.vote / r.total_vote) * (1 - power(0.5, r.n)) * r.best)::numeric, 3),
       r.n::INT,
       format('%s earlier line%s with %s', r.n, CASE WHEN r.n = 1 THEN '' ELSE 's' END,
              (SELECT initcap(string_agg(z.w, ' ' ORDER BY z.pos))
               FROM (SELECT a.w, a.pos FROM tgt a JOIN trn b ON b.w = a.w
                     WHERE a.id = r.tid AND b.id = r.top_rid
                     ORDER BY a.v DESC, a.pos LIMIT 3) z))
FROM ranked r
WHERE r.rk = 1
$$;

-- ── Re-learn one person's categories ─────────────────────────────────────────
-- Answers: lines checked (reviewed_at), set by hand, or covered by the
-- person's own rules. Everything else is re-scored from the original guess.
CREATE OR REPLACE FUNCTION public.relearn_categories(p_user UUID DEFAULT NULL)
RETURNS JSON LANGUAGE plpgsql SECURITY INVOKER SET search_path = public AS $$
DECLARE u     UUID := COALESCE(p_user, (SELECT public.my_user_ids() LIMIT 1));
        tg    UUID[];
        tr    UUID[];
        moved INT := 0;
        sure  INT := 0;
BEGIN
    IF u IS NULL THEN
        RETURN json_build_object('moved', 0, 'learned', 0);
    END IF;
    -- A signed-in caller may only re-learn their own lines
    IF auth.uid() IS NOT NULL AND u NOT IN (SELECT public.my_user_ids()) THEN
        RAISE EXCEPTION 'Not your account';
    END IF;

    SELECT array_agg(id) INTO tr FROM transactions
    WHERE user_id = u AND envelope IS NOT NULL
      AND (reviewed_at IS NOT NULL OR envelope_source IN ('manual', 'user'));
    SELECT array_agg(id) INTO tg FROM transactions
    WHERE user_id = u AND reviewed_at IS NULL AND COALESCE(envelope_source, '') NOT IN ('manual', 'user');

    IF tg IS NULL THEN
        RETURN json_build_object('moved', 0, 'learned', 0);
    END IF;

    WITH p AS (
        SELECT * FROM public.predict_envelopes(u, tg, COALESCE(tr, '{}'))
    ),
    calc AS (
        SELECT t.id, t.envelope AS old_env,
               (p.confidence >= 0.6 AND p.confidence > COALESCE(t.base_confidence, t.envelope_confidence, 0)) AS use_it,
               p.envelope AS l_env, p.confidence AS l_conf, p.reason AS l_reason,
               COALESCE(t.base_envelope, t.envelope) AS b_env,
               COALESCE(t.base_source, t.envelope_source) AS b_src,
               COALESCE(t.base_confidence, t.envelope_confidence) AS b_conf
        FROM transactions t LEFT JOIN p ON p.tx_id = t.id
        WHERE t.id = ANY (tg)
    ),
    fin AS (
        SELECT id, old_env, l_env, l_conf, l_reason,
               CASE WHEN use_it THEN l_env    ELSE b_env  END AS new_env,
               CASE WHEN use_it THEN 'learned' ELSE b_src END AS new_src,
               CASE WHEN use_it THEN l_conf   ELSE b_conf END AS new_conf
        FROM calc
    ),
    upd AS (
        UPDATE transactions t
        SET envelope = f.new_env, envelope_source = f.new_src, envelope_confidence = f.new_conf,
            learned_envelope = f.l_env, learned_confidence = f.l_conf, learned_reason = f.l_reason
        FROM fin f
        WHERE t.id = f.id
          AND (t.envelope IS DISTINCT FROM f.new_env OR t.envelope_source IS DISTINCT FROM f.new_src
               OR t.envelope_confidence IS DISTINCT FROM f.new_conf
               OR t.learned_envelope IS DISTINCT FROM f.l_env OR t.learned_confidence IS DISTINCT FROM f.l_conf
               OR t.learned_reason IS DISTINCT FROM f.l_reason)
        RETURNING f.old_env, f.new_env
    )
    SELECT count(*) FILTER (WHERE old_env IS DISTINCT FROM new_env) INTO moved FROM upd;

    SELECT count(*) INTO sure FROM transactions WHERE user_id = u AND envelope_source = 'learned';
    RETURN json_build_object('moved', moved, 'learned', sure);
END $$;

-- ── Keep the original guess on every new line ────────────────────────────────
CREATE OR REPLACE FUNCTION public.tx_keep_base()
RETURNS trigger LANGUAGE plpgsql SET search_path = public AS $$
BEGIN
    IF NEW.base_envelope IS NULL THEN
        NEW.base_envelope   := NEW.envelope;
        NEW.base_source     := NEW.envelope_source;
        NEW.base_confidence := NEW.envelope_confidence;
    END IF;
    RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS transactions_keep_base ON transactions;
CREATE TRIGGER transactions_keep_base BEFORE INSERT ON transactions
    FOR EACH ROW EXECUTE FUNCTION public.tx_keep_base();

-- ── Learn after each upload ──────────────────────────────────────────────────
CREATE OR REPLACE FUNCTION public.tx_learn_after_insert()
RETURNS trigger LANGUAGE plpgsql SET search_path = public AS $$
DECLARE u UUID;
BEGIN
    FOR u IN SELECT DISTINCT user_id FROM new_rows LOOP
        PERFORM public.relearn_categories(u);
    END LOOP;
    RETURN NULL;
END $$;
DROP TRIGGER IF EXISTS transactions_learn ON transactions;
CREATE TRIGGER transactions_learn AFTER INSERT ON transactions
    REFERENCING NEW TABLE AS new_rows
    FOR EACH STATEMENT EXECUTE FUNCTION public.tx_learn_after_insert();

-- ── Recategorize and confirm now teach straight away ─────────────────────────
CREATE OR REPLACE FUNCTION public.recategorize(p_tx UUID, p_envelope TEXT, p_scope TEXT, p_match TEXT DEFAULT NULL)
RETURNS JSON LANGUAGE plpgsql SECURITY INVOKER SET search_path = public AS $$
DECLARE t       transactions%ROWTYPE;
        rule_id UUID;
        pat     TEXT;
        n       INTEGER := 0;
        learned JSON;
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

    learned := public.relearn_categories(t.user_id);
    RETURN json_build_object('lines_changed', n, 'rule_id', rule_id, 'learned', learned);
END $$;

CREATE OR REPLACE FUNCTION public.confirm_category(p_tx UUID)
RETURNS VOID LANGUAGE plpgsql SECURITY INVOKER SET search_path = public AS $$
DECLARE u UUID;
BEGIN
    UPDATE transactions SET reviewed_at = NOW() WHERE id = p_tx RETURNING user_id INTO u;
    IF u IS NOT NULL THEN
        PERFORM public.relearn_categories(u);
    END IF;
END $$;

-- ── Who may call what ────────────────────────────────────────────────────────
REVOKE EXECUTE ON FUNCTION public.predict_envelopes(UUID, UUID[], UUID[]), public.relearn_categories(UUID),
    public.tx_keep_base(), public.tx_learn_after_insert() FROM anon, PUBLIC;
GRANT EXECUTE ON FUNCTION public.predict_envelopes(UUID, UUID[], UUID[]), public.relearn_categories(UUID)
    TO authenticated, service_role;
GRANT EXECUTE ON FUNCTION public.narration_tokens(TEXT) TO authenticated, service_role;
