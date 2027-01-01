BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '90s';
SET LOCAL search_path = pg_catalog, public;

CREATE TABLE public.work_device_authority (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    deployment uuid NOT NULL,
    credential_generation bigint NOT NULL CHECK (credential_generation > 0),
    key_digest text NOT NULL CHECK (key_digest ~ '^[A-Za-z0-9_-]{43}$'),
    changed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE public.work_device_subscriptions (
    device_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    login_ref uuid NOT NULL,
    user_id uuid NOT NULL,
    user_epoch bigint NOT NULL CHECK (user_epoch > 0),
    login_generation bigint NOT NULL CHECK (login_generation > 0),
    token_version bigint NOT NULL CHECK (token_version >= 0),
    deployment uuid NOT NULL,
    incarnation bigint NOT NULL CHECK (incarnation > 0),
    site text NOT NULL,
    credential_generation bigint NOT NULL CHECK (credential_generation > 0),
    key_digest text NOT NULL CHECK (key_digest ~ '^[A-Za-z0-9_-]{43}$'),
    consent_digest text UNIQUE NOT NULL CHECK (consent_digest ~ '^[A-Za-z0-9_-]{43}$'),
    endpoint_digest text CHECK (endpoint_digest ~ '^[A-Za-z0-9_-]{43}$'),
    credentials bytea CHECK (octet_length(credentials) BETWEEN 29 AND 4096),
    quiet_start text NOT NULL DEFAULT '',
    quiet_end text NOT NULL DEFAULT '',
    quiet_zone text NOT NULL DEFAULT '',
    revision bigint NOT NULL DEFAULT 1 CHECK (revision IN (1,2)),
    state text NOT NULL DEFAULT 'active' CHECK (state IN ('active','disabled')),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    disabled_at timestamptz,
    FOREIGN KEY(login_ref,user_id,user_epoch,login_generation,site,deployment,incarnation,token_version)
        REFERENCES public.web_login_instances(login_ref,user_id,user_epoch,generation,site,deployment,incarnation,token_version) ON DELETE CASCADE,
    CHECK (isfinite(created_at) AND created_at < expires_at AND expires_at <= created_at + interval '24 hours'),
    CHECK ((quiet_start='' AND quiet_end='' AND quiet_zone='') OR
        (quiet_start<>quiet_end AND quiet_start ~ '^([01][0-9]|2[0-3]):[0-5][0-9]$'
        AND quiet_end ~ '^([01][0-9]|2[0-3]):[0-5][0-9]$' AND length(quiet_zone) BETWEEN 3 AND 96)),
    CHECK ((state='active' AND revision=1 AND disabled_at IS NULL AND credentials IS NOT NULL AND endpoint_digest IS NOT NULL)
        OR (state='disabled' AND revision=2 AND disabled_at IS NOT NULL AND credentials IS NULL AND endpoint_digest IS NULL))
);
CREATE UNIQUE INDEX work_device_one_endpoint ON public.work_device_subscriptions(endpoint_digest) WHERE state='active';
CREATE INDEX work_device_login ON public.work_device_subscriptions(login_ref,device_id);
CREATE INDEX work_device_list ON public.work_device_subscriptions(user_id,user_epoch,created_at DESC,device_id DESC);
CREATE INDEX work_device_active ON public.work_device_subscriptions(user_id,user_epoch,device_id) WHERE state='active';
CREATE INDEX work_device_expiry ON public.work_device_subscriptions(expires_at,device_id) WHERE state='active';

CREATE UNIQUE INDEX work_device_notice_identity ON public.work_next_notices(notice_ref,user_id,epoch,action_ref,stage);
CREATE TABLE public.work_device_intents (
    notice_ref uuid PRIMARY KEY,
    user_id uuid NOT NULL,
    user_epoch bigint NOT NULL CHECK (user_epoch > 0),
    action_ref uuid NOT NULL,
    stage smallint NOT NULL CHECK (stage BETWEEN 0 AND 2),
    created_at timestamptz NOT NULL,
    UNIQUE (action_ref,user_id,user_epoch,stage),
    FOREIGN KEY(notice_ref,user_id,user_epoch,action_ref,stage)
        REFERENCES public.work_next_notices(notice_ref,user_id,epoch,action_ref,stage) ON DELETE CASCADE
);
CREATE INDEX work_device_intent_actor ON public.work_device_intents(user_id,user_epoch,action_ref);

CREATE TABLE public.work_delivery_queue (
    delivery_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    notice_ref uuid NOT NULL REFERENCES public.work_device_intents(notice_ref) ON DELETE CASCADE,
    device_id uuid NOT NULL REFERENCES public.work_device_subscriptions(device_id) ON DELETE CASCADE,
    subscription_version bigint NOT NULL CHECK (subscription_version > 0),
    state text NOT NULL DEFAULT 'queued' CHECK (state IN ('queued','leased','sending','accepted','unknown','failed','suppressed')),
    lease_epoch bigint NOT NULL DEFAULT 0 CHECK (lease_epoch >= 0),
    lease_until timestamptz,
    created_at timestamptz NOT NULL,
    next_at timestamptz NOT NULL,
    not_after timestamptz NOT NULL,
    attempts smallint NOT NULL DEFAULT 0 CHECK (attempts BETWEEN 0 AND 4),
    last_attempt_at timestamptz,
    released_at timestamptz,
    completed_at timestamptz,
    accepted_at timestamptz,
    delivered_at timestamptz,
    clicked_at timestamptz,
    action_completed_at timestamptz,
    locator_digest text UNIQUE CHECK (locator_digest ~ '^[A-Za-z0-9_-]{43}$'),
    locator_until timestamptz,
    metric_recorded boolean NOT NULL DEFAULT false,
    UNIQUE (notice_ref,device_id,subscription_version),
    CHECK (isfinite(created_at) AND not_after>created_at AND not_after<=created_at+interval '24 hours'),
    CHECK ((state IN ('leased','sending'))=(lease_until IS NOT NULL)),
    CHECK (lease_until IS NULL OR lease_epoch>0),
    CHECK ((state IN ('accepted','unknown','failed','suppressed'))=(completed_at IS NOT NULL)),
    CHECK ((state='accepted')=(accepted_at IS NOT NULL)),
    CHECK ((attempts=0)=(last_attempt_at IS NULL)),
    CHECK (state NOT IN ('sending','unknown','accepted') OR (released_at IS NOT NULL AND attempts>0)),
    CHECK (state NOT IN ('queued','leased') OR (released_at IS NULL AND attempts<4)),
    CHECK ((locator_digest IS NULL)=(locator_until IS NULL)),
    CHECK (locator_until IS NULL OR (released_at IS NOT NULL AND locator_until>released_at
        AND locator_until<=not_after AND locator_until<=released_at+interval '5 minutes')),
    CHECK (clicked_at IS NULL OR released_at IS NOT NULL),
    CHECK (delivered_at IS NULL OR accepted_at IS NOT NULL)
);
CREATE INDEX work_delivery_ready ON public.work_delivery_queue(next_at,delivery_id) WHERE state='queued';
CREATE INDEX work_delivery_leases ON public.work_delivery_queue(lease_until,delivery_id) WHERE state IN ('leased','sending');
CREATE INDEX work_delivery_target ON public.work_delivery_queue(device_id,delivery_id);
CREATE INDEX work_delivery_live ON public.work_delivery_queue(device_id,subscription_version) WHERE state IN ('queued','leased','sending');
CREATE INDEX work_delivery_cleanup ON public.work_delivery_queue(completed_at,delivery_id) WHERE completed_at IS NOT NULL;
CREATE INDEX work_delivery_locator_expiry ON public.work_delivery_queue(locator_until) WHERE locator_until IS NOT NULL;
CREATE INDEX work_delivery_metrics ON public.work_delivery_queue(completed_at) WHERE state IN ('unknown','accepted') AND NOT metric_recorded;

CREATE FUNCTION public.work_device_guard() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        PERFORM 1 FROM public.web_login_instances l WHERE l.login_ref=NEW.login_ref
            AND l.state='active' AND NEW.created_at>=l.issued_at AND NEW.expires_at<=l.absolute_end
            AND NEW.expires_at>clock_timestamp() FOR SHARE;
        IF NOT FOUND OR NEW.state<>'active' THEN
            RAISE EXCEPTION 'inactive login for device' USING ERRCODE='23514';
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.state<>'active' OR
        (NEW.device_id,NEW.login_ref,NEW.user_id,NEW.user_epoch,NEW.login_generation,NEW.token_version,
         NEW.deployment,NEW.incarnation,NEW.site,NEW.credential_generation,NEW.key_digest,NEW.consent_digest,
         NEW.created_at,NEW.expires_at,NEW.endpoint_digest)
        IS DISTINCT FROM
        (OLD.device_id,OLD.login_ref,OLD.user_id,OLD.user_epoch,OLD.login_generation,OLD.token_version,
         OLD.deployment,OLD.incarnation,OLD.site,OLD.credential_generation,OLD.key_digest,OLD.consent_digest,
         OLD.created_at,OLD.expires_at,OLD.endpoint_digest) THEN
        RAISE EXCEPTION 'device binding cannot change' USING ERRCODE='23514';
    END IF;
    IF NEW.state='disabled' THEN
        NEW.credentials:=NULL;
        NEW.endpoint_digest:=NULL;
        NEW.quiet_start:='';
        NEW.quiet_end:='';
        NEW.quiet_zone:='';
        UPDATE public.work_delivery_queue SET
            state=CASE WHEN state='sending' THEN 'unknown' WHEN state IN ('leased','queued') THEN 'suppressed' ELSE state END,
            completed_at=COALESCE(completed_at,NEW.disabled_at),
            lease_until=NULL,locator_digest=NULL,locator_until=NULL
        WHERE device_id=NEW.device_id AND (state IN ('queued','leased','sending') OR locator_digest IS NOT NULL);
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION public.work_device_delivery_guard() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        PERFORM 1 FROM public.work_device_subscriptions s
            JOIN public.work_device_intents i ON i.user_id=s.user_id AND i.user_epoch=s.user_epoch
            JOIN public.work_next_notices n USING(notice_ref)
            WHERE s.device_id=NEW.device_id AND i.notice_ref=NEW.notice_ref AND s.state='active'
                AND s.revision=NEW.subscription_version AND NEW.not_after<=s.expires_at
                AND NEW.not_after<=n.expires_at AND NEW.created_at>=s.created_at FOR SHARE OF s;
        IF NOT FOUND OR NEW.state<>'queued' THEN
            RAISE EXCEPTION 'invalid delivery target' USING ERRCODE='23514';
        END IF;
        RETURN NEW;
    END IF;
    IF (NEW.delivery_id,NEW.notice_ref,NEW.device_id,NEW.subscription_version,NEW.created_at)
         IS DISTINCT FROM (OLD.delivery_id,OLD.notice_ref,OLD.device_id,OLD.subscription_version,OLD.created_at)
        OR NEW.not_after>OLD.not_after OR NEW.lease_epoch<OLD.lease_epoch OR NEW.attempts<OLD.attempts
        OR (OLD.state='sending' AND NEW.state IN ('queued','leased'))
        OR (OLD.state IN ('accepted','unknown','failed','suppressed')
            AND (OLD.state,OLD.completed_at,OLD.accepted_at,OLD.released_at,OLD.attempts,OLD.lease_epoch)
                IS DISTINCT FROM (NEW.state,NEW.completed_at,NEW.accepted_at,NEW.released_at,NEW.attempts,NEW.lease_epoch))
        OR (OLD.clicked_at IS NOT NULL AND NEW.clicked_at IS DISTINCT FROM OLD.clicked_at)
        OR (OLD.delivered_at IS NOT NULL AND NEW.delivered_at IS DISTINCT FROM OLD.delivered_at)
        OR (OLD.action_completed_at IS NOT NULL AND NEW.action_completed_at IS DISTINCT FROM OLD.action_completed_at)
    THEN RAISE EXCEPTION 'invalid delivery transition' USING ERRCODE='23514'; END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION public.work_device_retire() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE
    at_time timestamptz:=clock_timestamp();
BEGIN
    IF TG_TABLE_NAME='web_login_instances' THEN
        UPDATE public.work_device_subscriptions SET state='disabled',revision=revision+1,disabled_at=at_time
            WHERE login_ref=OLD.login_ref AND state='active';
    ELSIF TG_TABLE_NAME='work_next_members' THEN
        IF NOT NEW.enabled THEN
            UPDATE public.work_device_subscriptions SET state='disabled',revision=revision+1,disabled_at=at_time
                WHERE user_id=NEW.user_id AND state='active';
        END IF;
    ELSIF TG_TABLE_NAME='work_next_control' THEN
        UPDATE public.work_device_subscriptions d SET state='disabled',revision=revision+1,disabled_at=at_time
            WHERE d.state='active' AND (NOT NEW.initialized OR NOT EXISTS(
                SELECT 1 FROM public.work_next_members m WHERE m.user_id=d.user_id AND m.enabled));
    ELSE
        UPDATE public.work_device_subscriptions SET state='disabled',revision=revision+1,disabled_at=at_time
            WHERE state='active';
    END IF;
    RETURN NULL;
END;
$$;

CREATE FUNCTION public.work_device_rotate() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='DELETE' OR (TG_OP='UPDATE' AND
        (NEW.deployment<>OLD.deployment OR NEW.credential_generation<=OLD.credential_generation)) THEN
        RAISE EXCEPTION 'device credential generation must advance' USING ERRCODE='23514';
    END IF;
    UPDATE public.work_delivery_queue q SET
        state=CASE WHEN q.state='sending' THEN 'unknown' WHEN q.state IN ('leased','queued') THEN 'suppressed' ELSE q.state END,
        completed_at=COALESCE(q.completed_at,clock_timestamp()),
        lease_until=NULL,locator_digest=NULL,locator_until=NULL
    FROM public.work_device_subscriptions d WHERE d.device_id=q.device_id AND d.deployment=NEW.deployment
        AND (d.credential_generation<>NEW.credential_generation OR d.key_digest<>NEW.key_digest)
        AND (q.state IN ('queued','leased','sending') OR q.locator_digest IS NOT NULL);
    RETURN NEW;
END;
$$;

CREATE TRIGGER work_device_guard BEFORE INSERT OR UPDATE ON public.work_device_subscriptions
    FOR EACH ROW EXECUTE FUNCTION public.work_device_guard();
CREATE TRIGGER work_device_delivery_guard BEFORE INSERT OR UPDATE ON public.work_delivery_queue
    FOR EACH ROW EXECUTE FUNCTION public.work_device_delivery_guard();
CREATE TRIGGER work_device_login_fence AFTER UPDATE ON public.web_login_instances
    FOR EACH ROW WHEN (OLD.state='active' AND NEW.state='revoked') EXECUTE FUNCTION public.work_device_retire();
CREATE TRIGGER work_device_mode_fence AFTER UPDATE ON public.work_mode
    FOR EACH ROW WHEN ((OLD.mode='on' AND NEW.mode<>'on') OR (OLD.notices_enabled AND NOT NEW.notices_enabled)
        OR (OLD.verified AND NOT NEW.verified) OR OLD.incarnation<>NEW.incarnation)
    EXECUTE FUNCTION public.work_device_retire();
CREATE TRIGGER work_device_next_fence AFTER UPDATE ON public.work_next_policies
    FOR EACH ROW WHEN (OLD.feature IN ('desk','push') AND OLD.generation<>NEW.generation)
    EXECUTE FUNCTION public.work_device_retire();
CREATE TRIGGER work_device_member_fence AFTER INSERT OR UPDATE ON public.work_next_members
    FOR EACH ROW EXECUTE FUNCTION public.work_device_retire();
CREATE TRIGGER work_device_control_fence AFTER UPDATE ON public.work_next_control
    FOR EACH ROW WHEN ((OLD.initialized AND NOT NEW.initialized) OR (OLD.all_users AND NOT NEW.all_users))
    EXECUTE FUNCTION public.work_device_retire();
CREATE TRIGGER work_device_rotate AFTER INSERT OR UPDATE OR DELETE ON public.work_device_authority
    FOR EACH ROW EXECUTE FUNCTION public.work_device_rotate();
REVOKE ALL ON FUNCTION public.work_device_guard(),public.work_device_delivery_guard(),
    public.work_device_retire(),public.work_device_rotate() FROM PUBLIC;
COMMIT;
