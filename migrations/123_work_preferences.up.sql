BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '90s';
SET LOCAL search_path = pg_catalog, public;

CREATE TABLE public.work_preference_policy (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    version smallint NOT NULL DEFAULT 1 CHECK (version IN (1,2)),
    switched_at timestamptz,
    CHECK ((version=2)=(switched_at IS NOT NULL))
);
INSERT INTO public.work_preference_policy(singleton) VALUES(true);
ALTER TABLE public.work_inbox_entries
    ADD COLUMN requested_until timestamptz,
    ADD COLUMN preference_policy smallint NOT NULL DEFAULT 1 CHECK (preference_policy IN (1,2)),
    ADD CONSTRAINT work_preference_snooze_check CHECK (preference_policy=1 OR snooze_until IS NULL
        OR (kind IN ('prepare','revise','follow_up') AND requested_until IS NOT NULL
        AND snooze_until <= requested_until AND requested_until <= snooze_at + interval '168 hours'
        AND snooze_until <= LEAST(due_at, COALESCE(hard_until,due_at) - interval '24 hours', hard_until - interval '30 minutes', requested_until)));
CREATE INDEX work_inbox_entries_delayed ON public.work_inbox_entries(user_id,epoch,snooze_until) WHERE snooze_until IS NOT NULL;

CREATE TABLE public.work_next_reminders (
    op_ref uuid PRIMARY KEY,
    requester_id uuid NOT NULL,
    requester_epoch bigint NOT NULL CHECK (requester_epoch > 0),
    intent_id text NOT NULL,
    user_id uuid NOT NULL,
    epoch bigint NOT NULL CHECK (epoch > 0),
    action_ref uuid NOT NULL,
    created_at timestamptz NOT NULL,
    CHECK (requester_id <> user_id),
    UNIQUE(requester_id,requester_epoch,intent_id)
);
CREATE INDEX work_next_reminders_requester ON public.work_next_reminders(requester_id,created_at);
CREATE INDEX work_next_reminders_recipient ON public.work_next_reminders(action_ref,user_id,epoch,created_at);
CREATE INDEX work_next_reminders_expiry ON public.work_next_reminders(created_at);
CREATE TABLE public.work_next_notices (
    notice_ref uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id uuid NOT NULL,
    epoch bigint NOT NULL CHECK (epoch > 0),
    action_ref uuid NOT NULL,
    stage smallint NOT NULL CHECK (stage BETWEEN 0 AND 2),
    channel text NOT NULL CHECK (channel IN ('inbox','device')),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL CHECK (created_at < expires_at),
    subscription_generation bigint NOT NULL DEFAULT 1 CHECK (subscription_generation > 0),
    platform_generation bigint NOT NULL DEFAULT 1 CHECK (platform_generation > 0),
    incarnation bigint NOT NULL DEFAULT 1 CHECK (incarnation > 0),
    read_at timestamptz,
    revision bigint NOT NULL DEFAULT 1,
    legacy_id uuid UNIQUE,
    UNIQUE (action_ref,user_id,epoch,stage,channel),
    CHECK ((revision=1 AND read_at IS NULL) OR (revision=2 AND read_at IS NOT NULL AND read_at>=created_at))
);
CREATE INDEX work_next_notices_list ON public.work_next_notices(user_id,epoch,created_at DESC,notice_ref DESC);
CREATE INDEX work_next_notices_unread ON public.work_next_notices(user_id,epoch,expires_at) WHERE read_at IS NULL;
CREATE INDEX work_next_notices_expiry ON public.work_next_notices(expires_at);

CREATE FUNCTION public.work_preference_insert() RETURNS trigger LANGUAGE plpgsql
SECURITY DEFINER SET search_path = pg_catalog, public AS $$
BEGIN
    SELECT version INTO STRICT NEW.preference_policy FROM public.work_preference_policy WHERE singleton FOR SHARE;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION public.work_preference_insert() FROM PUBLIC;
CREATE TRIGGER work_preference_insert BEFORE INSERT ON public.work_inbox_entries
    FOR EACH ROW EXECUTE FUNCTION public.work_preference_insert();

CREATE FUNCTION public.work_preference_switch() RETURNS trigger LANGUAGE plpgsql
SECURITY DEFINER SET search_path = pg_catalog, public AS $$
DECLARE
    observed timestamptz;
BEGIN
    IF TG_OP='DELETE' OR NEW.version<OLD.version THEN
        RAISE EXCEPTION 'preference policy cannot revert' USING ERRCODE='55000';
    END IF;
    IF OLD.version=NEW.version THEN RETURN OLD; END IF;
    observed := clock_timestamp();
    NEW.switched_at := observed;
    UPDATE public.work_operations SET state='closed_unused',reserved=false
        WHERE realm='work' AND state='open' AND kind='preference.set'
        AND target->>'subject'<>'subscribe';
    WITH previous AS MATERIALIZED (
        SELECT id,snooze_until AS requested,
            CASE WHEN kind IN ('prepare','revise','follow_up') AND snooze_until IS NOT NULL
            THEN LEAST(snooze_until,due_at,COALESCE(hard_until,due_at)-interval '24 hours',
                       hard_until-interval '30 minutes') END AS wake
        FROM public.work_inbox_entries WHERE preference_policy=1 FOR UPDATE
    ), applied AS (
        SELECT id,requested,CASE WHEN wake>observed THEN wake END AS effective FROM previous
    )
    UPDATE public.work_inbox_entries e SET preference_policy=2,requested_until=a.requested,
        snooze_at=CASE WHEN a.effective IS NOT NULL THEN e.snooze_at END,
        snooze_until=a.effective,
        snooze_version=e.snooze_version+CASE WHEN a.requested IS DISTINCT FROM a.effective THEN 1 ELSE 0 END
    FROM applied a WHERE a.id=e.id;
    UPDATE public.work_outbox o SET run_at=GREATEST(o.semantic_at,COALESCE(e.snooze_until,observed)),
        claim_ref=NULL,claim_until=NULL
    FROM public.work_inbox_entries e
    WHERE o.entry_id=e.id AND o.completed_at IS NULL AND o.level=0 AND e.requested_until IS NOT NULL
        AND e.highest_delivered<0;
    INSERT INTO public.work_next_notices(user_id,epoch,action_ref,stage,channel,created_at,expires_at,
        subscription_generation,platform_generation,incarnation,read_at,revision,legacy_id)
    SELECT n.user_id,n.epoch,o.action_ref,n.level,'inbox',n.created_at,n.created_at+interval '720 hours',
        u.subscription_generation,s.generation,s.incarnation,n.read_at,n.version,n.id
    FROM public.work_notices n JOIN public.work_desk_occurrences o ON o.legacy_id=n.entry_id
    JOIN public.work_inbox_users u ON u.user_id=n.user_id AND u.epoch=n.epoch
    CROSS JOIN public.work_inbox_state s
    WHERE s.singleton AND o.ended_at IS NULL AND n.created_at+interval '720 hours'>observed
    ON CONFLICT DO NOTHING;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION public.work_preference_switch() FROM PUBLIC;
CREATE TRIGGER work_preference_switch BEFORE UPDATE OR DELETE ON public.work_preference_policy
    FOR EACH ROW EXECUTE FUNCTION public.work_preference_switch();

CREATE FUNCTION public.work_preference_enable() RETURNS trigger LANGUAGE plpgsql
SECURITY DEFINER SET search_path = pg_catalog, public AS $$
BEGIN
    UPDATE public.work_preference_policy SET version=2 WHERE singleton AND version=1;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION public.work_preference_enable() FROM PUBLIC;
CREATE TRIGGER work_preference_enable AFTER INSERT OR UPDATE ON public.work_next_policies
    FOR EACH ROW WHEN (NEW.feature='desk' AND NEW.mode='on')
    EXECUTE FUNCTION public.work_preference_enable();
UPDATE public.work_preference_policy SET version=2 WHERE singleton AND version=1
    AND EXISTS (SELECT FROM public.work_next_policies WHERE feature='desk' AND mode='on');

COMMIT;
