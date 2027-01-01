BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';
SET LOCAL search_path = pg_catalog, public;

CREATE TABLE public.work_inbox_state (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    mode text NOT NULL CHECK (mode IN ('on','drain','blocked','off')),
    incarnation bigint NOT NULL CHECK (incarnation > 0),
    enabled boolean NOT NULL,
    generation bigint NOT NULL DEFAULT 1 CHECK (generation > 0),
    enabled_from timestamptz,
    CHECK (enabled = (enabled_from IS NOT NULL))
);

INSERT INTO public.work_inbox_state(mode,incarnation,enabled,enabled_from)
SELECT mode,incarnation,notices_enabled AND verified AND mode IN ('on','drain'),
       CASE WHEN notices_enabled AND verified AND mode IN ('on','drain') THEN clock_timestamp() END
FROM public.work_mode WHERE singleton;

CREATE TABLE public.work_inbox_users (
    user_id uuid NOT NULL REFERENCES public.work_accounts(user_id),
    epoch bigint NOT NULL CHECK (epoch > 0),
    subscribed boolean NOT NULL DEFAULT true,
    subscription_generation bigint NOT NULL DEFAULT 1 CHECK (subscription_generation > 0),
    enabled_from timestamptz DEFAULT '-infinity',
    preference_version bigint NOT NULL DEFAULT 0 CHECK (preference_version >= 0),
    last_seq bigint NOT NULL DEFAULT 0 CHECK (last_seq >= 0),
    snapshot_version bigint NOT NULL DEFAULT 0 CHECK (snapshot_version >= 0),
    PRIMARY KEY (user_id,epoch),
    CHECK (subscribed = (enabled_from IS NOT NULL))
);

CREATE TABLE public.work_inbox_seats (
    item_id uuid NOT NULL REFERENCES public.work_items(id) ON DELETE CASCADE,
    slot text NOT NULL CHECK (slot IN ('L','R1','R2','R3','R4','R5')),
    incumbent uuid,
    vacancy_generation bigint NOT NULL CHECK (vacancy_generation >= 0),
    attention_generation bigint NOT NULL CHECK (attention_generation >= 0),
    needs_attention boolean NOT NULL,
    PRIMARY KEY (item_id,slot),
    FOREIGN KEY (item_id,incumbent) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    CHECK (incumbent IS NOT NULL OR vacancy_generation > 0),
    CHECK (NOT needs_attention OR (incumbent IS NULL AND attention_generation > 0))
);

CREATE TABLE public.work_inbox_entries (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL REFERENCES public.work_items(id) ON DELETE CASCADE,
    user_id uuid NOT NULL,
    epoch bigint NOT NULL,
    kind text NOT NULL CHECK (kind IN ('fill_seat','verify_offer','accept_offer','prepare','revise',
        'answer','check_answer','follow_up','review','draft_expiring','inactive','submitted',
        'changes_requested','assigned','accepted','canceled')),
    slot text NOT NULL CHECK (slot IN ('O','L','R1','R2','R3','R4','R5')),
    term_id uuid,
    source_id uuid NOT NULL,
    delivery_id uuid,
    available_since timestamptz NOT NULL,
    due_at timestamptz,
    hard_until timestamptz,
    expires_at timestamptz,
    snooze_at timestamptz,
    snooze_until timestamptz,
    snooze_version bigint NOT NULL DEFAULT 0 CHECK (snooze_version >= 0),
    highest_delivered bigint NOT NULL DEFAULT -1 CHECK (highest_delivered BETWEEN -1 AND 2),
    UNIQUE (id,user_id,epoch),
    UNIQUE (item_id,user_id,epoch,kind,slot,source_id),
    FOREIGN KEY (user_id,epoch) REFERENCES public.work_inbox_users(user_id,epoch) ON DELETE CASCADE,
    FOREIGN KEY (item_id,term_id) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY (item_id,delivery_id) REFERENCES public.work_deliveries(item_id,id) ON DELETE CASCADE,
    CHECK ((kind='accept_offer') = (term_id IS NULL)),
    CHECK ((kind IN ('accept_offer','verify_offer')) = (hard_until IS NOT NULL)),
    CHECK ((kind IN ('draft_expiring','inactive','submitted','changes_requested','assigned','accepted','canceled')) = (expires_at IS NOT NULL)),
    CHECK (expires_at IS NULL OR expires_at > available_since),
    CHECK (hard_until IS NULL OR hard_until > available_since),
    CHECK ((snooze_at IS NULL) = (snooze_until IS NULL)),
    CHECK (snooze_until IS NULL OR (expires_at IS NULL AND snooze_until > snooze_at
        AND snooze_until <= snooze_at + interval '168 hours'
        AND snooze_until <= COALESCE(hard_until,due_at,'infinity'::timestamptz)))
);
CREATE INDEX work_inbox_entries_person ON public.work_inbox_entries(user_id,epoch,item_id,id);
CREATE INDEX work_inbox_entries_expiry ON public.work_inbox_entries(expires_at,item_id) WHERE expires_at IS NOT NULL;
CREATE INDEX work_inbox_entries_hard ON public.work_inbox_entries(hard_until,item_id) WHERE hard_until IS NOT NULL;

CREATE TABLE public.work_outbox (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    entry_id uuid NOT NULL,
    user_id uuid NOT NULL,
    epoch bigint NOT NULL,
    level bigint NOT NULL CHECK (level BETWEEN 0 AND 2),
    semantic_at timestamptz NOT NULL,
    run_at timestamptz NOT NULL,
    subscription_generation bigint NOT NULL CHECK (subscription_generation > 0),
    platform_generation bigint NOT NULL CHECK (platform_generation > 0),
    incarnation bigint NOT NULL CHECK (incarnation > 0),
    claim_ref uuid,
    claim_until timestamptz,
    completed_at timestamptz,
    outcome text CHECK (outcome IN ('processed','unavailable')),
    UNIQUE (entry_id,level),
    FOREIGN KEY (entry_id,user_id,epoch) REFERENCES public.work_inbox_entries(id,user_id,epoch) ON DELETE CASCADE,
    CHECK (run_at >= semantic_at),
    CHECK ((claim_ref IS NULL) = (claim_until IS NULL)),
    CHECK ((completed_at IS NULL) = (outcome IS NULL)),
    CHECK (claim_ref IS NULL OR completed_at IS NULL)
);
CREATE INDEX work_outbox_ready ON public.work_outbox(run_at,id) WHERE completed_at IS NULL;
CREATE INDEX work_outbox_person ON public.work_outbox(user_id,epoch,semantic_at) WHERE completed_at IS NULL;
CREATE INDEX work_outbox_expiry ON public.work_outbox(completed_at) WHERE completed_at IS NOT NULL;

CREATE TABLE public.work_notices (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    entry_id uuid NOT NULL,
    user_id uuid NOT NULL,
    epoch bigint NOT NULL,
    seq bigint NOT NULL CHECK (seq > 0),
    level bigint NOT NULL CHECK (level BETWEEN 0 AND 2),
    kind text NOT NULL CHECK (kind IN ('ordinary','due_24h','overdue','draft_expiring','inactive',
        'submitted','changes_requested','assigned','accepted','canceled')),
    version bigint NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL,
    read_at timestamptz,
    FOREIGN KEY (entry_id,user_id,epoch) REFERENCES public.work_inbox_entries(id,user_id,epoch) ON DELETE CASCADE,
    UNIQUE (user_id,epoch,seq),
    UNIQUE (entry_id,level),
    CHECK (level = CASE kind WHEN 'due_24h' THEN 1 WHEN 'overdue' THEN 2 ELSE 0 END),
    CHECK ((version=1 AND read_at IS NULL) OR (version=2 AND read_at IS NOT NULL AND read_at>=created_at))
);
CREATE INDEX work_notices_unread ON public.work_notices(user_id,epoch,seq DESC) WHERE read_at IS NULL;

CREATE TABLE public.work_archives (
    user_id uuid NOT NULL,
    epoch bigint NOT NULL,
    item_id uuid NOT NULL REFERENCES public.work_items(id) ON DELETE CASCADE,
    archived boolean NOT NULL,
    version bigint NOT NULL CHECK (version > 0),
    PRIMARY KEY (user_id,epoch,item_id),
    FOREIGN KEY (user_id,epoch) REFERENCES public.work_inbox_users(user_id,epoch) ON DELETE CASCADE
);
CREATE INDEX work_archives_item ON public.work_archives(item_id);

CREATE TABLE public.work_inbox_snapshots (
    id uuid PRIMARY KEY REFERENCES public.work_snapshots(id) ON DELETE CASCADE,
    login_digest text NOT NULL,
    mode_epoch bigint NOT NULL CHECK (mode_epoch > 0),
    version bigint NOT NULL CHECK (version > 0),
    is_notice boolean NOT NULL,
    high_water bigint NOT NULL CHECK (high_water >= 0),
    notice_view text NOT NULL CHECK (notice_view IN ('','all','read','unread')),
    CHECK (is_notice = (notice_view <> ''))
);

CREATE TABLE public.work_inbox_segments (
    snapshot_id uuid NOT NULL REFERENCES public.work_inbox_snapshots(id) ON DELETE CASCADE,
    segment bigint NOT NULL CHECK (segment >= 0),
    refs jsonb NOT NULL CHECK (jsonb_typeof(refs)='array' AND jsonb_array_length(refs) BETWEEN 1 AND 256),
    PRIMARY KEY (snapshot_id,segment)
);

CREATE TABLE public.work_inbox_pages (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    snapshot_id uuid NOT NULL REFERENCES public.work_inbox_snapshots(id) ON DELETE CASCADE,
    cursor_id uuid UNIQUE,
    scanned bigint NOT NULL CHECK (scanned >= 0),
    notice_ids uuid[] NOT NULL CHECK (cardinality(notice_ids) <= 100)
);
CREATE INDEX work_inbox_pages_snapshot ON public.work_inbox_pages(snapshot_id);

ALTER TABLE public.work_inbox_state
    ADD COLUMN pilot_generation bigint NOT NULL DEFAULT 1 CHECK (pilot_generation > 0);

CREATE FUNCTION public.work_metric_pilot_change() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
    IF TG_TABLE_NAME = 'work_mode' OR EXISTS (
        SELECT 1 FROM public.work_mode WHERE singleton AND pilot_users IS NULL
    ) THEN
        UPDATE public.work_inbox_state SET pilot_generation = pilot_generation + 1 WHERE singleton;
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_metric_pilot_list AFTER UPDATE OF pilot_users ON public.work_mode
    FOR EACH ROW WHEN (OLD.pilot_users IS DISTINCT FROM NEW.pilot_users)
    EXECUTE FUNCTION public.work_metric_pilot_change();
CREATE TRIGGER work_metric_pilot_exception AFTER UPDATE OF pilot ON public.work_accounts
    FOR EACH ROW WHEN (OLD.pilot IS DISTINCT FROM NEW.pilot)
    EXECUTE FUNCTION public.work_metric_pilot_change();

CREATE TABLE public.work_metric_publications (
    item_id uuid PRIMARY KEY REFERENCES public.work_items(id) ON DELETE CASCADE,
    pilot_generation bigint NOT NULL CHECK (pilot_generation > 0),
    pilot_scope text NOT NULL CHECK (pilot_scope IN ('all','exceptions','list')),
    features text[] NOT NULL CHECK (
        array_ndims(features)=1 AND array_lower(features,1)=1 AND cardinality(features) BETWEEN 1 AND 13
        AND features[1]='items' AND array_position(features,NULL) IS NULL
        AND features <@ ARRAY['items','agent_sharing','agent_sharing:drain','sources','p1_sources','notices',
            'parts','files','consensus','sessions','interactions','flows','plans','rosters',
            'parts:finishing','files:finishing','consensus:finishing','sessions:finishing',
            'interactions:finishing','flows:finishing','plans:finishing','rosters:finishing']
    )
);

CREATE TABLE public.work_metric_waits (
    item_id uuid NOT NULL REFERENCES public.work_metric_publications(item_id) ON DELETE CASCADE,
    kind text NOT NULL CHECK (kind IN ('fill_seat','verify_offer','accept_offer','prepare','revise',
        'answer','check_answer','follow_up','review')),
    samples_us bigint[] NOT NULL CHECK (
        array_ndims(samples_us)=1 AND array_lower(samples_us,1)=1 AND cardinality(samples_us) BETWEEN 1 AND 128
        AND array_position(samples_us,NULL) IS NULL AND 0<=ALL(samples_us)
    ),
    omitted bigint NOT NULL DEFAULT 0 CHECK (omitted>=0 AND (omitted=0 OR cardinality(samples_us)=128)),
    PRIMARY KEY (item_id,kind)
);

CREATE FUNCTION public.work_metric_clear() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
    DELETE FROM public.work_metric_publications WHERE item_id=NEW.id;
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_metric_clear AFTER UPDATE OF cleared_at ON public.work_items
    FOR EACH ROW WHEN (OLD.cleared_at IS NULL AND NEW.cleared_at IS NOT NULL)
    EXECUTE FUNCTION public.work_metric_clear();
REVOKE ALL ON FUNCTION public.work_metric_pilot_change(),public.work_metric_clear() FROM PUBLIC;

COMMIT;
