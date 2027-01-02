BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '90s';
SET LOCAL search_path = pg_catalog, public;

CREATE TABLE public.web_login_instances (
    login_ref uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id uuid NOT NULL REFERENCES public.users(id) ON DELETE CASCADE,
    user_epoch bigint NOT NULL CHECK (user_epoch > 0),
    token_version bigint NOT NULL CHECK (token_version >= 0),
    generation bigint NOT NULL DEFAULT 1 CHECK (generation > 0),
    deployment uuid NOT NULL,
    incarnation bigint NOT NULL CHECK (incarnation > 0),
    site text NOT NULL CHECK (length(site) BETWEEN 9 AND 300 AND site ~ '^https?://[^/?#@[:space:]]+$'),
    issued_at timestamptz NOT NULL,
    absolute_end timestamptz NOT NULL,
    state text NOT NULL DEFAULT 'active' CHECK (state IN ('active','revoked')),
    revoked_at timestamptz,
    UNIQUE (login_ref,user_id,user_epoch,generation,site,deployment,incarnation,token_version),
    CHECK (absolute_end > issued_at AND absolute_end <= issued_at + interval '24 hours'),
    CHECK ((state = 'revoked') = (revoked_at IS NOT NULL))
);
CREATE INDEX web_login_instances_user ON public.web_login_instances(user_id,user_epoch,login_ref);
CREATE INDEX web_login_instances_live ON public.web_login_instances(user_id,token_version,absolute_end) WHERE state='active';
CREATE INDEX web_login_instances_cleanup ON public.web_login_instances(absolute_end,login_ref);

CREATE TABLE public.login_revocations (
    login_ref uuid PRIMARY KEY REFERENCES public.web_login_instances(login_ref) ON DELETE CASCADE,
    secret_hash bytea NOT NULL UNIQUE CHECK (octet_length(secret_hash) = 32),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    consumed_at timestamptz,
    CHECK (expires_at > created_at AND expires_at <= created_at + interval '24 hours')
);
CREATE INDEX login_revocations_cleanup ON public.login_revocations(expires_at,login_ref);

CREATE TABLE public.web_login_handoffs (
    code_hash text PRIMARY KEY REFERENCES public.oauth_login_codes(code_hash) ON DELETE CASCADE,
    user_id uuid NOT NULL REFERENCES public.users(id) ON DELETE CASCADE,
    user_epoch bigint NOT NULL CHECK (user_epoch > 0),
    token_version bigint NOT NULL CHECK (token_version >= 0),
    deployment uuid NOT NULL,
    incarnation bigint NOT NULL CHECK (incarnation > 0),
    control_epoch bigint NOT NULL CHECK (control_epoch > 0),
    site text NOT NULL CHECK (length(site) BETWEEN 9 AND 300 AND site ~ '^https?://[^/?#@[:space:]]+$'),
    expires_at timestamptz NOT NULL
);
CREATE INDEX web_login_handoff_user ON public.web_login_handoffs(user_id);
CREATE INDEX web_login_handoff_expiry ON public.web_login_handoffs(expires_at);

CREATE FUNCTION public.web_login_transition() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
BEGIN
    IF OLD.state <> 'active' OR NEW.state <> 'revoked' OR NEW.revoked_at IS NULL OR
        (NEW.login_ref,NEW.user_id,NEW.user_epoch,NEW.token_version,NEW.generation,NEW.deployment,
            NEW.incarnation,NEW.site,NEW.issued_at,NEW.absolute_end)
        IS DISTINCT FROM
        (OLD.login_ref,OLD.user_id,OLD.user_epoch,OLD.token_version,OLD.generation,OLD.deployment,
            OLD.incarnation,OLD.site,OLD.issued_at,OLD.absolute_end)
    THEN RAISE EXCEPTION 'invalid web login transition'; END IF;
    UPDATE public.login_revocations SET consumed_at=NEW.revoked_at
        WHERE login_ref=NEW.login_ref AND consumed_at IS NULL;
    RETURN NEW;
END;
$$;
CREATE TRIGGER web_login_transition BEFORE UPDATE ON public.web_login_instances
    FOR EACH ROW EXECUTE FUNCTION public.web_login_transition();

CREATE FUNCTION public.web_login_retire() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE
    actor uuid;
    at_time timestamptz := clock_timestamp();
BEGIN
    IF TG_TABLE_NAME = 'work_mode' THEN
        UPDATE public.web_login_instances SET state='revoked',revoked_at=at_time WHERE state='active';
        RETURN NULL;
    END IF;
    IF TG_TABLE_NAME = 'users' THEN
        actor:=OLD.id;
    ELSE
        actor:=OLD.user_id;
    END IF;
    UPDATE public.web_login_instances SET state='revoked',revoked_at=at_time
        WHERE user_id=actor AND state='active';
    RETURN NULL;
END;
$$;
CREATE TRIGGER web_login_user_version AFTER UPDATE OF token_version ON public.users
    FOR EACH ROW WHEN (OLD.token_version IS DISTINCT FROM NEW.token_version)
    EXECUTE FUNCTION public.web_login_retire();
CREATE TRIGGER web_login_account_epoch AFTER UPDATE ON public.work_accounts
    FOR EACH ROW WHEN (OLD.epoch IS DISTINCT FROM NEW.epoch OR (NOT OLD.erased AND NEW.erased))
    EXECUTE FUNCTION public.web_login_retire();
CREATE TRIGGER web_login_recovery AFTER UPDATE ON public.work_mode
    FOR EACH ROW WHEN (OLD.incarnation IS DISTINCT FROM NEW.incarnation OR (OLD.verified AND NOT NEW.verified))
    EXECUTE FUNCTION public.web_login_retire();
REVOKE ALL ON FUNCTION public.web_login_transition(),public.web_login_retire() FROM PUBLIC;
COMMIT;
