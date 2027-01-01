BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '90s';
SET LOCAL search_path = pg_catalog, public;

CREATE TABLE public.work_desk_occurrences (
    action_ref uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    deployment uuid NOT NULL,
    legacy_id uuid NOT NULL UNIQUE,
    user_id uuid NOT NULL,
    epoch bigint NOT NULL CHECK (epoch > 0),
    item_id uuid NOT NULL,
    slot text NOT NULL,
    term_id uuid,
    kind text NOT NULL,
    source_id uuid NOT NULL,
    occurrence bigint NOT NULL CHECK (occurrence > 0),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    first_seen_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    from_history boolean NOT NULL DEFAULT false,
    ended_at timestamptz,
    UNIQUE (deployment,item_id,user_id,epoch,slot,kind,occurrence),
    UNIQUE (action_ref,user_id,epoch)
);
CREATE UNIQUE INDEX work_desk_occurrences_active ON public.work_desk_occurrences
    (deployment,item_id,user_id,epoch,slot,kind,source_id) WHERE ended_at IS NULL;
CREATE INDEX work_desk_occurrences_person ON public.work_desk_occurrences
    (user_id,epoch,item_id,action_ref) WHERE ended_at IS NULL;
CREATE INDEX work_desk_occurrences_ended ON public.work_desk_occurrences(ended_at) WHERE ended_at IS NOT NULL;

CREATE TABLE public.work_desk_changes (
    source text NOT NULL,
    commit_tx xid8 NOT NULL DEFAULT pg_current_xact_id(),
    event_no bigint NOT NULL CHECK (event_no > 0),
    user_id uuid NOT NULL,
    epoch bigint NOT NULL CHECK (epoch > 0),
    action_ref uuid NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    event text NOT NULL CHECK (event IN ('open','revise','end','bootstrap')),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (source,commit_tx,event_no),
    UNIQUE (action_ref,revision)
);
CREATE INDEX work_desk_changes_person ON public.work_desk_changes(user_id,epoch,source,commit_tx,event_no);
CREATE INDEX work_desk_changes_expiry ON public.work_desk_changes(recorded_at);

CREATE TABLE public.work_desk_refs (
    action_ref uuid PRIMARY KEY,
    user_id uuid NOT NULL,
    epoch bigint NOT NULL CHECK (epoch > 0),
    source text NOT NULL CHECK (length(source) BETWEEN 1 AND 48),
    source_key text NOT NULL CHECK (length(source_key) BETWEEN 1 AND 512),
    purpose text NOT NULL CHECK (purpose IN ('desk','handover','closeout')),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL CHECK (created_at < expires_at),
    UNIQUE (action_ref,user_id,epoch)
);
CREATE INDEX work_desk_refs_person ON public.work_desk_refs(user_id,epoch,source,source_key);
CREATE INDEX work_desk_refs_expiry ON public.work_desk_refs(expires_at);

CREATE TABLE public.work_desk_preferences (
    action_ref uuid PRIMARY KEY,
    user_id uuid NOT NULL,
    epoch bigint NOT NULL CHECK (epoch > 0),
    source text NOT NULL,
    source_key text NOT NULL,
    version bigint NOT NULL CHECK (version > 0),
    policy bigint NOT NULL CHECK (policy >= 2),
    requested_until timestamptz,
    effective_until timestamptz,
    updated_at timestamptz NOT NULL,
    CHECK ((requested_until IS NULL) = (effective_until IS NULL)),
    CHECK (effective_until IS NULL OR (updated_at < effective_until AND effective_until <= requested_until
        AND requested_until <= updated_at + interval '168 hours'))
);
CREATE INDEX work_desk_preferences_person ON public.work_desk_preferences(user_id,epoch,source,action_ref);
CREATE INDEX work_desk_preferences_expiry ON public.work_desk_preferences(effective_until) WHERE effective_until IS NOT NULL;

CREATE TABLE public.work_desk_page_sessions (
    page_ref uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    deployment uuid NOT NULL,
    incarnation bigint NOT NULL CHECK (incarnation > 0),
    user_id uuid NOT NULL,
    epoch bigint NOT NULL CHECK (epoch > 0),
    site_digest text NOT NULL CHECK (length(site_digest) BETWEEN 1 AND 128),
    login_digest text NOT NULL CHECK (length(login_digest) BETWEEN 1 AND 128),
    policy_digest text NOT NULL CHECK (length(policy_digest) BETWEEN 1 AND 128),
    filters jsonb NOT NULL CHECK (jsonb_typeof(filters)='object'),
    ordering smallint NOT NULL DEFAULT 1 CHECK (ordering > 0),
    coverage_generation uuid NOT NULL DEFAULT gen_random_uuid(),
    source_fences jsonb NOT NULL CHECK (jsonb_typeof(source_fences)='object'),
    members jsonb NOT NULL CHECK (jsonb_typeof(members)='array'),
    as_of timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    notified boolean NOT NULL DEFAULT false,
    CHECK (as_of < expires_at AND expires_at <= as_of + interval '5 minutes')
);
CREATE INDEX work_desk_page_sessions_person ON public.work_desk_page_sessions
    (deployment,user_id,site_digest,as_of DESC,page_ref);
CREATE INDEX work_desk_page_sessions_expiry ON public.work_desk_page_sessions(expires_at);
CREATE TABLE public.work_desk_pages (
    cursor uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    page_ref uuid NOT NULL REFERENCES public.work_desk_page_sessions(page_ref) ON DELETE CASCADE,
    kind text NOT NULL CHECK (kind IN ('groups','more','source','handover','closeout','notices')),
    scan_pos integer NOT NULL CHECK (scan_pos >= 0),
    group_ref uuid,
    source text,
    after_key text,
    CHECK ((kind='more')=(group_ref IS NOT NULL)),
    CHECK ((kind='source')=(source IS NOT NULL)),
    CHECK ((kind='source')=(after_key IS NOT NULL)),
    UNIQUE NULLS NOT DISTINCT (page_ref,kind,scan_pos,group_ref,source,after_key)
);

CREATE FUNCTION public.work_desk_mode_change() RETURNS trigger LANGUAGE plpgsql
SECURITY DEFINER SET search_path = pg_catalog, public AS $$
BEGIN
    DELETE FROM public.work_desk_page_sessions;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION public.work_desk_mode_change() FROM PUBLIC;
CREATE TRIGGER work_desk_mode_change AFTER UPDATE ON public.work_mode FOR EACH ROW
    WHEN ((OLD.deployment,OLD.incarnation,OLD.verified,OLD.mode,OLD.mode_epoch,OLD.ready) IS DISTINCT FROM
          (NEW.deployment,NEW.incarnation,NEW.verified,NEW.mode,NEW.mode_epoch,NEW.ready))
    EXECUTE FUNCTION public.work_desk_mode_change();

LOCK TABLE public.work_inbox_entries IN SHARE ROW EXCLUSIVE MODE;
INSERT INTO public.work_desk_occurrences(deployment,legacy_id,user_id,epoch,item_id,slot,term_id,kind,source_id,occurrence,from_history)
SELECT m.deployment,e.id,e.user_id,e.epoch,e.item_id,e.slot,e.term_id,e.kind,e.source_id,
       row_number() OVER (PARTITION BY e.item_id,e.user_id,e.epoch,e.slot,e.kind ORDER BY e.available_since,e.id),true
FROM public.work_inbox_entries e CROSS JOIN public.work_mode m
WHERE e.expires_at IS NULL AND m.singleton;
INSERT INTO public.work_desk_changes(source,event_no,user_id,epoch,action_ref,revision,event)
SELECT 'work',row_number() OVER (ORDER BY action_ref),user_id,epoch,action_ref,revision,'bootstrap'
FROM public.work_desk_occurrences;

CREATE FUNCTION public.work_desk_occurrence_change() RETURNS trigger LANGUAGE plpgsql
SECURITY DEFINER SET search_path = pg_catalog, public AS $$
DECLARE
    site uuid;
    row_changed public.work_desk_occurrences;
    change text;
BEGIN
    IF TG_OP='DELETE' THEN
        IF OLD.expires_at IS NOT NULL THEN RETURN OLD; END IF;
        change := 'end';
        UPDATE public.work_desk_occurrences SET ended_at=clock_timestamp(),revision=revision+1
            WHERE legacy_id=OLD.id AND ended_at IS NULL RETURNING * INTO row_changed;
    ELSIF TG_OP='INSERT' THEN
        IF NEW.expires_at IS NOT NULL THEN RETURN NEW; END IF;
        SELECT deployment INTO STRICT site FROM public.work_mode WHERE singleton;
        change := 'open';
        INSERT INTO public.work_desk_occurrences(deployment,legacy_id,user_id,epoch,item_id,slot,term_id,kind,source_id,occurrence)
        SELECT site,NEW.id,NEW.user_id,NEW.epoch,NEW.item_id,NEW.slot,NEW.term_id,NEW.kind,NEW.source_id,
            COALESCE(max(occurrence),0)+1 FROM public.work_desk_occurrences WHERE deployment=site
            AND item_id=NEW.item_id AND user_id=NEW.user_id AND epoch=NEW.epoch AND slot=NEW.slot AND kind=NEW.kind
        RETURNING * INTO row_changed;
    ELSE
        IF (OLD.id,OLD.item_id,OLD.user_id,OLD.epoch,OLD.term_id,OLD.slot,OLD.kind,OLD.source_id,OLD.expires_at IS NULL)
           IS DISTINCT FROM
           (NEW.id,NEW.item_id,NEW.user_id,NEW.epoch,NEW.term_id,NEW.slot,NEW.kind,NEW.source_id,NEW.expires_at IS NULL) THEN
            RAISE EXCEPTION 'work desk identity must be replaced' USING ERRCODE='23514';
        END IF;
        IF NEW.expires_at IS NOT NULL OR
           (OLD.snooze_version,OLD.due_at,OLD.hard_until,OLD.delivery_id) IS NOT DISTINCT FROM
           (NEW.snooze_version,NEW.due_at,NEW.hard_until,NEW.delivery_id) THEN RETURN NEW; END IF;
        change := 'revise';
        UPDATE public.work_desk_occurrences SET revision=revision+1 WHERE legacy_id=NEW.id AND ended_at IS NULL
            RETURNING * INTO row_changed;
    END IF;
    IF NOT FOUND THEN RAISE EXCEPTION 'missing desk occurrence' USING ERRCODE='55000'; END IF;
    INSERT INTO public.work_desk_changes(source,event_no,user_id,epoch,action_ref,revision,event)
    SELECT 'work',COALESCE(max(event_no),0)+1,row_changed.user_id,row_changed.epoch,row_changed.action_ref,row_changed.revision,change
    FROM public.work_desk_changes WHERE source='work' AND commit_tx=pg_current_xact_id();
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION public.work_desk_occurrence_change() FROM PUBLIC;
CREATE TRIGGER work_desk_occurrence_change AFTER INSERT OR UPDATE OR DELETE ON public.work_inbox_entries
    FOR EACH ROW EXECUTE FUNCTION public.work_desk_occurrence_change();

COMMIT;
