-- ============================================================
-- 008: Link a sign-up to existing data only once the email is proven
-- ============================================================
-- Data loaded before someone signs up (a profile with their email and no
-- sign-in yet) is handed to the first account created with that email.
-- Until now that happened the moment the account was created, before the
-- email was confirmed. With email confirmation switched off, anyone could
-- sign up with another person's address and be given their statements.
--
-- Now a profile is claimed only when the email is proven: confirmed through
-- the emailed link, or vouched for by Google at sign-in (Google accounts
-- arrive already confirmed). Emails are matched without regard to case.
-- A sign-up whose email matches no profile gets a new, empty one as before.

CREATE OR REPLACE FUNCTION public.handle_new_user()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = public AS $$
BEGIN
    -- Already has a profile (a confirmation arriving after sign-up): nothing to do
    IF EXISTS (SELECT 1 FROM public.users WHERE auth_id = NEW.id) THEN
        RETURN NEW;
    END IF;

    IF NEW.email_confirmed_at IS NOT NULL THEN
        UPDATE public.users SET auth_id = NEW.id, updated_at = NOW()
        WHERE lower(email) = lower(NEW.email) AND auth_id IS NULL;
    END IF;

    -- No profile claimed: create one, unless an unclaimed profile is waiting for
    -- this email to be confirmed (it is claimed then, by the trigger below)
    IF NOT EXISTS (SELECT 1 FROM public.users WHERE auth_id = NEW.id)
       AND NOT EXISTS (SELECT 1 FROM public.users WHERE lower(email) = lower(NEW.email)) THEN
        INSERT INTO public.users (id, auth_id, email, full_name, currency, created_at, updated_at)
        VALUES (NEW.id, NEW.id, NEW.email,
                COALESCE(NEW.raw_user_meta_data->>'full_name', NEW.raw_user_meta_data->>'name',
                         split_part(NEW.email, '@', 1)),
                'NGN', NOW(), NOW())
        ON CONFLICT (id) DO NOTHING;
    END IF;

    INSERT INTO public.user_settings (user_id, base_salary)
    SELECT id, 0 FROM public.users WHERE auth_id = NEW.id
    ON CONFLICT (user_id) DO NOTHING;
    RETURN NEW;
END $$;
REVOKE EXECUTE ON FUNCTION public.handle_new_user() FROM anon, authenticated, PUBLIC;

-- Claim the waiting profile when the emailed link is opened
DROP TRIGGER IF EXISTS on_auth_user_confirmed ON auth.users;
CREATE TRIGGER on_auth_user_confirmed
    AFTER UPDATE OF email_confirmed_at ON auth.users
    FOR EACH ROW
    WHEN (OLD.email_confirmed_at IS NULL AND NEW.email_confirmed_at IS NOT NULL)
    EXECUTE FUNCTION public.handle_new_user();
