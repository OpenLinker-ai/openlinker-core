BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';
SET LOCAL search_path=pg_catalog,public;

CREATE TABLE public.work_next_control (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    initialized boolean NOT NULL DEFAULT false,
    all_users boolean NOT NULL DEFAULT false,
    synthetic boolean NOT NULL DEFAULT false,
    generation bigint NOT NULL DEFAULT 1 CHECK(generation>0),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO public.work_next_control(singleton) VALUES(true);

CREATE TABLE public.work_next_policies (
    feature text PRIMARY KEY CHECK(feature IN ('desk','handover','tracking','regression','required_checks',
        'snapshots','fresh_sessions','proposal_files','annotations','push')),
    mode text NOT NULL DEFAULT 'disabled' CHECK(mode IN ('disabled','finishing','on')),
    generation bigint NOT NULL DEFAULT 1 CHECK(generation>0),
    config_version bigint NOT NULL DEFAULT 1 CHECK(config_version>0),
    required_protocol integer NOT NULL DEFAULT 2 CHECK(required_protocol>=2),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO public.work_next_policies(feature)
SELECT unnest(ARRAY['desk','handover','tracking','regression','required_checks','snapshots',
    'fresh_sessions','proposal_files','annotations','push']);

CREATE TABLE public.work_next_members (
    user_id uuid PRIMARY KEY REFERENCES public.work_accounts(user_id),
    enabled boolean NOT NULL,
    generation bigint NOT NULL DEFAULT 1 CHECK(generation>0),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE public.work_next_instances (
    instance_id uuid PRIMARY KEY,
    protocol integer NOT NULL CHECK(protocol>0),
    features jsonb NOT NULL CHECK(jsonb_typeof(features)='object'),
    config_version bigint NOT NULL DEFAULT 1 CHECK(config_version>0),
    pilot_digest text NOT NULL CHECK(length(pilot_digest) BETWEEN 1 AND 160),
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    heartbeat_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    retired_at timestamptz,
    CHECK(isfinite(heartbeat_at) AND started_at<=heartbeat_at AND isfinite(started_at)),
    CHECK(retired_at IS NULL OR (isfinite(retired_at) AND retired_at>=started_at))
);
CREATE INDEX work_next_instances_live ON public.work_next_instances(heartbeat_at,instance_id) WHERE retired_at IS NULL;

CREATE TABLE public.work_next_operations (
    op_ref uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    deployment uuid NOT NULL,
    user_id uuid NOT NULL REFERENCES public.work_accounts(user_id),
    epoch bigint NOT NULL CHECK(epoch>0),
    incarnation bigint NOT NULL CHECK(incarnation>0),
    intent_id text NOT NULL CHECK(length(intent_id)=43),
    window_start timestamptz NOT NULL,
    client_nonce uuid,
    kind text,
    feature text REFERENCES public.work_next_policies(feature),
    target jsonb NOT NULL DEFAULT '{}' CHECK(jsonb_typeof(target)='object' AND pg_column_size(target)<=8192),
    condition text CHECK(condition ~ '^[A-Z][1-9][0-9]{0,15}$'),
    item_id uuid,
    term_id uuid,
    key_digest text UNIQUE CHECK(length(key_digest)=43),
    fingerprint text CHECK(length(fingerprint)=43),
    generations jsonb NOT NULL DEFAULT '{}' CHECK(jsonb_typeof(generations)='object'),
    state text NOT NULL CHECK(state IN ('open','committed','closed_unused','rejected')),
    issued_at timestamptz NOT NULL,
    admit_until timestamptz NOT NULL,
    retain_until timestamptz NOT NULL,
    result jsonb CHECK(jsonb_typeof(result)='object' AND pg_column_size(result)<=32768),
    status integer,
    reason text CHECK(reason ~ '^[a-z0-9_]{1,96}$'),
    UNIQUE(deployment,user_id,epoch,intent_id),
    CHECK(isfinite(window_start) AND window_start<=issued_at AND issued_at<window_start+interval '24 hours'),
    CHECK(issued_at<admit_until AND admit_until<=issued_at+interval '24 hours' AND
        admit_until<=retain_until AND retain_until<=issued_at+interval '720 hours'),
    CHECK((state='committed')=(result IS NOT NULL)),
    CHECK((state='open' AND status IS NULL AND reason IS NULL) OR
          (state='committed' AND status IS NOT NULL AND status IN (200,201) AND reason IS NULL) OR
          (state='rejected' AND status IS NOT NULL AND status BETWEEN 400 AND 499 AND status<>429 AND reason IS NOT NULL) OR
          (state='closed_unused' AND status IS NULL AND reason IS NOT NULL)),
    CHECK((kind IS NOT NULL AND length(kind) BETWEEN 1 AND 80 AND feature IS NOT NULL AND key_digest IS NOT NULL
            AND fingerprint IS NOT NULL AND client_nonce IS NOT NULL AND generations<>'{}') OR
          (kind IS NULL AND state='closed_unused' AND feature IS NULL AND key_digest IS NULL AND fingerprint IS NULL
            AND client_nonce IS NULL AND target='{}' AND condition IS NULL AND item_id IS NULL AND term_id IS NULL AND generations='{}'))
);
CREATE INDEX work_next_operations_recent ON public.work_next_operations(deployment,user_id,epoch,issued_at DESC,op_ref DESC);
CREATE INDEX work_next_operations_due ON public.work_next_operations(admit_until,op_ref) WHERE state='open';
CREATE INDEX work_next_operations_remove ON public.work_next_operations(retain_until,op_ref);
CREATE INDEX work_next_operations_open ON public.work_next_operations(feature,user_id,epoch) WHERE state='open';
CREATE INDEX work_next_operations_item ON public.work_next_operations(item_id,term_id) WHERE item_id IS NOT NULL;

CREATE TABLE public.work_next_previews (
    preview_ref uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    purpose text NOT NULL CHECK(length(purpose) BETWEEN 1 AND 80),
    user_id uuid NOT NULL REFERENCES public.work_accounts(user_id),
    epoch bigint NOT NULL CHECK(epoch>0),
    feature text NOT NULL REFERENCES public.work_next_policies(feature),
    generation bigint NOT NULL CHECK(generation>0),
    binding text NOT NULL CHECK(length(binding)=43),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL,
    consumed_at timestamptz,
    CHECK(isfinite(created_at) AND expires_at>created_at AND expires_at<=created_at+interval '24 hours'),
    CHECK(consumed_at IS NULL OR (consumed_at>=created_at AND consumed_at<expires_at)),
    UNIQUE(user_id,epoch,purpose,preview_ref)
);
CREATE INDEX work_next_previews_cleanup ON public.work_next_previews(expires_at,preview_ref);

CREATE FUNCTION public.work_next_advance() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    modified boolean;
BEGIN
    IF TG_OP='DELETE' OR NEW.generation IS DISTINCT FROM OLD.generation THEN
        RAISE EXCEPTION 'invalid generation transition' USING ERRCODE='23514';
    END IF;
    IF TG_TABLE_NAME='work_next_policies' THEN
        IF NEW.feature<>OLD.feature OR NEW.required_protocol<OLD.required_protocol OR NEW.config_version<OLD.config_version THEN
            RAISE EXCEPTION 'invalid policy transition' USING ERRCODE='23514';
        END IF;
        modified:=(NEW.mode,NEW.required_protocol,NEW.config_version) IS DISTINCT FROM (OLD.mode,OLD.required_protocol,OLD.config_version);
    ELSIF TG_TABLE_NAME='work_next_members' THEN
        IF NEW.user_id<>OLD.user_id THEN
            RAISE EXCEPTION 'invalid member transition' USING ERRCODE='23514';
        END IF;
        modified:=NEW.enabled<>OLD.enabled;
    ELSE
        IF OLD.initialized AND NOT NEW.initialized THEN
            RAISE EXCEPTION 'cannot reset collaboration policy' USING ERRCODE='23514';
        END IF;
        modified:=(NEW.initialized,NEW.all_users,NEW.synthetic) IS DISTINCT FROM (OLD.initialized,OLD.all_users,OLD.synthetic);
    END IF;
    IF modified THEN
        NEW.generation:=OLD.generation+1;
        NEW.updated_at:=clock_timestamp();
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION public.work_next_fence() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    who uuid;
    changed text[];
    cause text:='policy_changed';
BEGIN
    IF TG_TABLE_NAME='work_next_policies' THEN
        IF NEW.generation=OLD.generation THEN RETURN NULL; END IF;
        changed:=CASE NEW.feature
            WHEN 'desk' THEN NULL
            WHEN 'tracking' THEN ARRAY['tracking','regression','required_checks']
            WHEN 'regression' THEN ARRAY['regression','required_checks']
            WHEN 'snapshots' THEN ARRAY['snapshots','fresh_sessions','proposal_files']
            WHEN 'fresh_sessions' THEN ARRAY['fresh_sessions','proposal_files']
            ELSE ARRAY[NEW.feature] END;
    ELSIF TG_TABLE_NAME='work_next_members' THEN
        IF TG_OP='UPDATE' AND NEW.generation=OLD.generation THEN RETURN NULL; END IF;
        who:=NEW.user_id;
        cause:='membership_changed';
    ELSIF TG_TABLE_NAME='work_accounts' THEN
        IF NEW.epoch=OLD.epoch THEN RETURN NULL; END IF;
        who:=NEW.user_id;
        cause:='eligibility_changed';
    ELSIF TG_TABLE_NAME='work_mode' THEN
        IF (NEW.incarnation,NEW.mode,NEW.verified,NEW.ready) IS NOT DISTINCT FROM (OLD.incarnation,OLD.mode,OLD.verified,OLD.ready) THEN
            changed:=ARRAY[]::text[];
            IF NEW.extensions->'sessions' IS DISTINCT FROM OLD.extensions->'sessions' THEN
                changed:=changed||ARRAY['snapshots','fresh_sessions','proposal_files'];
            END IF;
            IF NEW.extensions->'files' IS DISTINCT FROM OLD.extensions->'files' THEN
                changed:=changed||ARRAY['proposal_files','required_checks'];
            END IF;
            IF (NEW.extensions->'parts',NEW.extensions->'consensus') IS DISTINCT FROM (OLD.extensions->'parts',OLD.extensions->'consensus') THEN
                changed:=changed||ARRAY['required_checks'];
            END IF;
            IF NEW.notices_enabled<>OLD.notices_enabled THEN
                changed:=changed||ARRAY['push'];
            END IF;
            IF cardinality(changed)=0 THEN RETURN NULL; END IF;
        ELSIF NEW.incarnation<>OLD.incarnation OR NOT NEW.verified THEN
            cause:='restored';
        END IF;
    ELSIF NEW.generation=OLD.generation THEN
        RETURN NULL;
    END IF;
    UPDATE public.work_next_operations SET state='closed_unused',reason=cause
        WHERE state='open' AND (who IS NULL OR user_id=who) AND (changed IS NULL OR feature=ANY(changed));
    DELETE FROM public.work_next_previews WHERE
        (who IS NULL OR user_id=who) AND (changed IS NULL OR feature=ANY(changed));
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_next_policy_change BEFORE UPDATE OR DELETE ON public.work_next_policies FOR EACH ROW EXECUTE FUNCTION public.work_next_advance();
CREATE TRIGGER work_next_member_change BEFORE UPDATE OR DELETE ON public.work_next_members FOR EACH ROW EXECUTE FUNCTION public.work_next_advance();
CREATE TRIGGER work_next_control_change BEFORE UPDATE OR DELETE ON public.work_next_control FOR EACH ROW EXECUTE FUNCTION public.work_next_advance();
CREATE TRIGGER work_next_policy_fence AFTER UPDATE ON public.work_next_policies FOR EACH ROW EXECUTE FUNCTION public.work_next_fence();
CREATE TRIGGER work_next_member_fence AFTER INSERT OR UPDATE ON public.work_next_members FOR EACH ROW EXECUTE FUNCTION public.work_next_fence();
CREATE TRIGGER work_next_control_fence AFTER UPDATE ON public.work_next_control FOR EACH ROW EXECUTE FUNCTION public.work_next_fence();
CREATE TRIGGER work_next_account_fence AFTER UPDATE OF eligible,pilot,erased ON public.work_accounts FOR EACH ROW EXECUTE FUNCTION public.work_next_fence();
CREATE TRIGGER work_next_mode_fence AFTER UPDATE ON public.work_mode FOR EACH ROW EXECUTE FUNCTION public.work_next_fence();
REVOKE ALL ON FUNCTION public.work_next_advance(),public.work_next_fence() FROM PUBLIC;
CREATE TABLE public.work_next_admin_changes (
    case_ref uuid PRIMARY KEY CHECK(case_ref<>'00000000-0000-0000-0000-000000000000'::uuid),
    deployment uuid NOT NULL,
    incarnation bigint NOT NULL CHECK(incarnation>0),
    mode_epoch bigint NOT NULL CHECK(mode_epoch>0),
    action text NOT NULL CHECK(action IN ('next-mode','next-member','next-retire','next-native','next-delegation')),
    feature text REFERENCES public.work_next_policies(feature),
    scope_digest text NOT NULL CHECK(scope_digest ~ '^[A-Za-z0-9_-]{43}$'),
    from_generation bigint NOT NULL CHECK(from_generation>=0),
    generation bigint NOT NULL CHECK(generation>0 AND generation=from_generation+1),
    previous text NOT NULL,
    current_value text NOT NULL CHECK(current_value<>previous),
    reviewer_digest text NOT NULL CHECK(reviewer_digest ~ '^[A-Za-z0-9_-]{43}$'),
    statement_sha256 text NOT NULL UNIQUE CHECK(statement_sha256 ~ '^[a-f0-9]{64}$' AND statement_sha256<>repeat('0',64)),
    record_sha256 text NOT NULL UNIQUE CHECK(record_sha256 ~ '^[a-f0-9]{64}$' AND record_sha256<>repeat('0',64)),
    changed_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK(isfinite(changed_at)),
    UNIQUE(deployment,incarnation,action,scope_digest,generation),
    CHECK((action='next-mode' AND feature IS NOT NULL AND from_generation>0
            AND previous IN ('on','finishing','disabled') AND current_value IN ('on','finishing','disabled'))
       OR (action IN ('next-member','next-native') AND feature IS NULL
            AND previous IN ('enabled','disabled') AND current_value IN ('enabled','disabled'))
       OR (action='next-delegation' AND feature IS NULL
            AND previous ~ '^(none|on|finishing|disabled|enabled)(:[1-9][0-9]{0,15}){0,6}$'
            AND current_value ~ '^(on|finishing|disabled|enabled)(:[1-9][0-9]{0,15}){1,6}$')
       OR (action='next-retire' AND feature IS NULL AND from_generation=0
            AND previous='serving' AND current_value='retired'))
);
CREATE INDEX work_next_admin_changes_review ON public.work_next_admin_changes(incarnation,changed_at,case_ref);
CREATE FUNCTION public.work_next_admin_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP<>'INSERT' OR NOT EXISTS (
        SELECT FROM public.work_mode m WHERE m.singleton AND m.deployment=NEW.deployment
        AND m.incarnation=NEW.incarnation AND m.mode_epoch=NEW.mode_epoch AND m.verified AND m.ready
    ) THEN
        RAISE EXCEPTION 'invalid governance record' USING ERRCODE='23514';
    END IF;
    NEW.changed_at:=clock_timestamp();
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_next_admin_guard BEFORE INSERT OR UPDATE OR DELETE ON public.work_next_admin_changes
    FOR EACH ROW EXECUTE FUNCTION public.work_next_admin_guard();
REVOKE ALL ON FUNCTION public.work_next_admin_guard() FROM PUBLIC;
REVOKE ALL ON TABLE public.work_next_admin_changes FROM PUBLIC;
CREATE TABLE public.work_next_metric_windows (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    deployment uuid NOT NULL,
    incarnation bigint NOT NULL CHECK (incarnation > 0),
    schema_version smallint NOT NULL DEFAULT 2 CHECK (schema_version = 2),
    source text NOT NULL CHECK (source IN ('engineering','drill','baseline','trial')),
    profile text NOT NULL CHECK (profile IN ('team','tracking','lab','required','snapshot','session','files','comments','device','parallel')),
    build_sha256 text NOT NULL CHECK (build_sha256 ~ '^[0-9a-f]{64}$'),
    inputs_sha256 text NOT NULL CHECK (inputs_sha256 ~ '^[0-9a-f]{64}$'),
    rules_sha256 text NOT NULL CHECK (rules_sha256 ~ '^[0-9a-f]{64}$'),
    registered_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    starts_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    ends_at timestamptz NOT NULL,
    discarded bigint NOT NULL DEFAULT 0 CHECK (discarded >= 0),
    CHECK (registered_at <= starts_at AND starts_at < ends_at AND isfinite(ends_at)),
    CHECK (profile <> 'lab' OR source IN ('engineering','drill')),
    EXCLUDE USING gist (int8range(incarnation,incarnation,'[]') WITH &&, tstzrange(starts_at,ends_at,'[)') WITH &&)
);

CREATE TABLE public.work_next_metric_events (
    window_id uuid NOT NULL REFERENCES public.work_next_metric_windows(id),
    kind text NOT NULL CHECK (kind IN ('enrolled','obligation_opened','obligation_closed','condition_verified','action_committed',
        'unknown_started','unknown_resolved','responsibility_changed','handover_checked','delivery_corrected','accepted',
        'changes_requested','canceled','delivered','permission_requested','reminded','read','device_accepted','device_unknown','missing')),
    source text NOT NULL CHECK (source IN ('items','desk','tracking','regression','required_checks','snapshots','fresh_sessions',
        'proposal_files','annotations','push','handover','interactions','delegation')),
    item_alias text CHECK (item_alias ~ '^[0-9a-f]{64}$'),
    occurrence text NOT NULL CHECK (occurrence ~ '^[0-9a-f]{64}$'),
    generation bigint NOT NULL CHECK (generation > 0),
    occurred_at timestamptz NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL,
    cohort text NOT NULL CHECK (cohort IN ('pilot','control','unknown')),
    entry text NOT NULL CHECK (entry IN ('standard','next','system')),
    role text NOT NULL CHECK (role IN ('owner','lead','reviewer','candidate','operator','approver','author','member','system','unknown')),
    activity text NOT NULL DEFAULT 'other' CHECK (activity IN ('fill_seat','verify_offer','accept_offer','prepare','revise',
        'answer','check_answer','follow_up','review','other')),
    features text[] NOT NULL CHECK (
        array_ndims(features)=1 AND array_lower(features,1)=1 AND cardinality(features) BETWEEN 1 AND 32
        AND array_position(features,NULL) IS NULL AND features <@ ARRAY['items','agent_sharing','agent_sharing:drain',
            'sources','p1_sources','notices','parts','files','consensus','sessions','interactions','flows','plans','rosters',
            'parts:finishing','files:finishing','consensus:finishing','sessions:finishing','interactions:finishing','flows:finishing',
            'plans:finishing','rosters:finishing','desk','tracking','regression','required_checks','snapshots','fresh_sessions',
            'proposal_files','annotations','push','handover','delegation','desk:finishing','tracking:finishing','regression:finishing',
            'required_checks:finishing','snapshots:finishing','fresh_sessions:finishing','proposal_files:finishing',
            'annotations:finishing','push:finishing','handover:finishing']),
    PRIMARY KEY(window_id,source,occurrence,generation,kind),
    CHECK (isfinite(occurred_at) AND occurred_at <= recorded_at AND recorded_at < expires_at AND expires_at <= occurred_at + interval '720 hours'),
    CHECK (kind <> 'enrolled' OR item_alias IS NOT NULL)
);
CREATE UNIQUE INDEX work_next_metric_enrollment ON public.work_next_metric_events(window_id,item_alias) WHERE kind='enrolled';
CREATE INDEX work_next_metric_expiry ON public.work_next_metric_events(expires_at);
CREATE INDEX work_next_metric_item ON public.work_next_metric_events(window_id,item_alias,kind);

CREATE FUNCTION public.work_next_metric_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog,public AS $$
BEGIN
    IF TG_TABLE_NAME='work_next_metric_windows' THEN
        IF TG_OP='INSERT' THEN
            NEW.registered_at:=statement_timestamp();
            IF NEW.discarded<>0 OR NOT EXISTS (SELECT 1 FROM public.work_mode m
                WHERE m.singleton AND m.verified AND m.mode<>'blocked' AND m.deployment=NEW.deployment AND m.incarnation=NEW.incarnation) THEN
                RAISE EXCEPTION 'invalid metric registration';
            END IF;
            IF NEW.source IN ('baseline','trial') THEN
                IF NOT EXISTS (SELECT 1 FROM public.work_next_control WHERE singleton AND NOT synthetic) THEN
                    RAISE EXCEPTION 'invalid metric origin';
                END IF;
            END IF;
        ELSIF pg_trigger_depth()<2 OR (to_jsonb(NEW)-'discarded') IS DISTINCT FROM (to_jsonb(OLD)-'discarded')
                OR NEW.discarded<=OLD.discarded THEN
            RAISE EXCEPTION 'immutable metric registration';
        END IF;
    ELSIF TG_OP='INSERT' THEN
        NEW.recorded_at:=clock_timestamp();
        IF NOT EXISTS (SELECT 1 FROM public.work_next_metric_windows w JOIN public.work_mode m
                ON m.singleton AND m.verified AND m.ready AND m.mode<>'blocked' AND m.deployment=w.deployment AND m.incarnation=w.incarnation
                WHERE w.id=NEW.window_id AND w.starts_at<=NEW.occurred_at AND NEW.occurred_at<w.ends_at) THEN
            RAISE EXCEPTION 'metric outside registration';
        END IF;
        IF EXISTS (SELECT 1 FROM public.work_next_metric_windows WHERE id=NEW.window_id AND source IN ('baseline','trial')) THEN
            IF NOT EXISTS (SELECT 1 FROM public.work_next_control WHERE singleton AND NOT synthetic) THEN
                RAISE EXCEPTION 'invalid metric origin';
            END IF;
        END IF;
    ELSIF (to_jsonb(NEW)-'expires_at') IS DISTINCT FROM (to_jsonb(OLD)-'expires_at') OR NEW.expires_at>=OLD.expires_at THEN
        RAISE EXCEPTION 'immutable metric event';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_next_metric_windows_guard BEFORE INSERT OR UPDATE ON public.work_next_metric_windows
    FOR EACH ROW EXECUTE FUNCTION public.work_next_metric_guard();
CREATE TRIGGER work_next_metric_events_guard BEFORE INSERT OR UPDATE ON public.work_next_metric_events
    FOR EACH ROW EXECUTE FUNCTION public.work_next_metric_guard();

CREATE FUNCTION public.work_next_metric_discard() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog,public AS $$
BEGIN
    UPDATE public.work_next_metric_windows w SET discarded=w.discarded+d.n
        FROM (SELECT window_id,count(*) AS n FROM removed GROUP BY window_id) d WHERE w.id=d.window_id;
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_next_metric_discard AFTER DELETE ON public.work_next_metric_events
    REFERENCING OLD TABLE AS removed FOR EACH STATEMENT EXECUTE FUNCTION public.work_next_metric_discard();

CREATE FUNCTION public.work_next_metric_trim() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog,public SET lock_timeout = '50ms' AS $$
DECLARE
    w uuid;
    alias_key text;
BEGIN
    IF TG_OP='UPDATE' AND NEW.cleared_at IS NULL AND NEW.body_until>=clock_timestamp()+interval '720 hours' THEN
        RETURN NULL;
    END IF;
    FOR w IN SELECT id FROM public.work_next_metric_windows WHERE ends_at>clock_timestamp()-interval '720 hours' ORDER BY id LOOP
        alias_key:=encode(sha256(convert_to(w::text||'/item/'||OLD.id::text,'UTF8')),'hex');
        IF TG_OP='DELETE' OR NEW.cleared_at IS NOT NULL OR NEW.body_until<=clock_timestamp() THEN
            DELETE FROM public.work_next_metric_events WHERE window_id=w AND item_alias=alias_key;
        ELSIF NEW.body_until IS NOT NULL THEN
            UPDATE public.work_next_metric_events SET expires_at=NEW.body_until
                WHERE window_id=w AND item_alias=alias_key AND expires_at>NEW.body_until;
        END IF;
    END LOOP;
    RETURN NULL;
EXCEPTION WHEN lock_not_available OR deadlock_detected OR undefined_table OR insufficient_privilege THEN
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_next_metric_trim AFTER UPDATE OF cleared_at,body_until ON public.work_items
    FOR EACH ROW WHEN (NEW.cleared_at IS NOT NULL OR NEW.body_until IS NOT NULL)
    EXECUTE FUNCTION public.work_next_metric_trim();
CREATE TRIGGER work_next_metric_remove AFTER DELETE ON public.work_items
    FOR EACH ROW EXECUTE FUNCTION public.work_next_metric_trim();
REVOKE ALL ON FUNCTION public.work_next_metric_guard(),public.work_next_metric_discard(),public.work_next_metric_trim() FROM PUBLIC;
COMMIT;
