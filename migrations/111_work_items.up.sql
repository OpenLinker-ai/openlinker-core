BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';
SET LOCAL search_path = pg_catalog, public;

ALTER TABLE public.work_run_origins ADD COLUMN source_id uuid NOT NULL DEFAULT gen_random_uuid() UNIQUE;

CREATE TABLE public.work_mode (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    deployment uuid NOT NULL DEFAULT gen_random_uuid(),
    mode text NOT NULL DEFAULT 'off' CHECK (mode IN ('off','blocked','drain','on')),
    mode_epoch bigint NOT NULL DEFAULT 1 CHECK (mode_epoch > 0),
    control_epoch bigint NOT NULL DEFAULT 1 CHECK (control_epoch > 0),
    invite_epoch bigint NOT NULL DEFAULT 1 CHECK (invite_epoch > 0),
    incarnation bigint NOT NULL DEFAULT 1 CHECK (incarnation > 0),
    sources_enabled boolean NOT NULL DEFAULT false,
    p1_sources_enabled boolean NOT NULL DEFAULT false,
    notices_enabled boolean NOT NULL DEFAULT false,
    extensions jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(extensions)='object'),
    pilot_users uuid[],
    verified boolean NOT NULL DEFAULT true,
    ready boolean NOT NULL DEFAULT false,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (NOT p1_sources_enabled OR sources_enabled)
);
INSERT INTO public.work_mode(singleton) VALUES (true);

CREATE TABLE public.work_accounts (
    user_id uuid PRIMARY KEY,
    epoch bigint NOT NULL DEFAULT 1 CHECK (epoch>0),
    eligible boolean NOT NULL,
    applicant_ref text NOT NULL UNIQUE DEFAULT gen_random_uuid()::text,
    invalidated_at timestamptz,
    erased boolean NOT NULL DEFAULT false,
    pilot boolean NOT NULL DEFAULT true,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    display_revision bigint NOT NULL DEFAULT 1,
    CHECK (eligible=(invalidated_at IS NULL)),
    CHECK (NOT (eligible AND (erased OR NOT pilot)))
);
CREATE TABLE public.work_invalidations (
    user_id uuid NOT NULL,
    epoch bigint NOT NULL,
    effective_at timestamptz NOT NULL,
    fact_order bigint NOT NULL,
    reason text NOT NULL CHECK(reason IN ('disabled','deleted','withdrawn')),
    PRIMARY KEY(user_id,epoch)
);
CREATE INDEX work_invalidations_order ON public.work_invalidations(effective_at,fact_order,user_id);

CREATE FUNCTION public.work_guard_account() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog,public AS $$
DECLARE
    stamp timestamptz;
BEGIN
    IF NEW.user_id<>OLD.user_id OR NEW.epoch<>OLD.epoch OR (OLD.erased AND NOT NEW.erased) THEN
        RAISE EXCEPTION 'invalid work account change';
    END IF;
    IF OLD.eligible AND NOT NEW.eligible THEN
        stamp:=clock_timestamp();
        NEW.invalidated_at:=stamp;
        INSERT INTO public.work_invalidations(user_id,epoch,effective_at,fact_order,reason)
        VALUES(OLD.user_id,OLD.epoch,stamp,pg_current_xact_id()::text::bigint,
            CASE WHEN NEW.erased THEN 'deleted' WHEN NOT NEW.pilot THEN 'withdrawn' ELSE 'disabled' END);
        NEW.epoch:=OLD.epoch+1;
        NEW.applicant_ref:=gen_random_uuid()::text;
        DELETE FROM public.work_run_origins WHERE user_id=OLD.user_id AND epoch=OLD.epoch;
    ELSIF NEW.eligible THEN
        NEW.invalidated_at:=NULL;
    ELSE
        NEW.invalidated_at:=OLD.invalidated_at;
    END IF;
    NEW.updated_at:=clock_timestamp();
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_guard_account BEFORE UPDATE ON public.work_accounts
FOR EACH ROW EXECUTE FUNCTION public.work_guard_account();

CREATE FUNCTION public.work_sync_user() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog,public AS $$
DECLARE
    uid uuid;
    allowed boolean;
    invited boolean;
    removed boolean;
    renamed boolean;
BEGIN
    IF TG_OP='UPDATE' AND NEW.id<>OLD.id THEN
        RAISE EXCEPTION 'immutable account identity';
    END IF;
    removed:=TG_OP='DELETE';
    uid:=CASE WHEN removed THEN OLD.id ELSE NEW.id END;
    IF TG_OP='INSERT' AND EXISTS(SELECT 1 FROM public.work_accounts WHERE user_id=uid AND erased) THEN
        RAISE EXCEPTION 'retired account identity';
    END IF;
    SELECT COALESCE(uid=ANY(pilot_users),true) INTO STRICT invited FROM public.work_mode WHERE singleton;
    allowed:=NOT removed AND NEW.disabled_at IS NULL AND NEW.deleted_at IS NULL;
    renamed:=TG_OP='UPDATE' AND NEW.display_name IS DISTINCT FROM OLD.display_name;
    INSERT INTO public.work_accounts AS a(user_id,eligible,invalidated_at,erased,pilot)
    VALUES(uid,allowed AND invited,CASE WHEN allowed AND invited THEN NULL ELSE clock_timestamp() END,removed,invited)
    ON CONFLICT(user_id) DO UPDATE SET
        eligible=allowed AND a.pilot AND NOT a.erased,
        erased=removed OR a.erased,
        display_revision=a.display_revision+CASE WHEN renamed OR removed THEN 1 ELSE 0 END;
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_sync_user AFTER INSERT OR DELETE OR UPDATE OF id,disabled_at,deleted_at,display_name ON public.users
FOR EACH ROW EXECUTE FUNCTION public.work_sync_user();

CREATE TABLE public.work_items (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_code text NOT NULL UNIQUE,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision>0),
    state text NOT NULL DEFAULT 'draft' CHECK(state IN ('draft','open','working','review','accepted','canceled')),
    owner_id uuid NOT NULL,
    mode text NOT NULL DEFAULT '' CHECK(mode IN ('','request','self')),
    policy text NOT NULL DEFAULT '' CHECK(policy IN ('','assignable','independent')),
    review_mode text NOT NULL DEFAULT 'single' CHECK(review_mode IN ('single','unanimous')),
    reviewer_count bigint NOT NULL DEFAULT 1 CHECK(reviewer_count BETWEEN 1 AND 5),
    brief_ref text,
    brief jsonb,
    extensions jsonb NOT NULL DEFAULT '{}' CHECK(jsonb_typeof(extensions)='object'),
    next_version bigint NOT NULL DEFAULT 1 CHECK (next_version>0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz,
    due_at timestamptz,
    draft_until timestamptz DEFAULT clock_timestamp()+interval '720 hours',
    frozen_at timestamptz,
    closed_at timestamptz,
    body_until timestamptz,
    hold_until timestamptz,
    closure text NOT NULL DEFAULT '',
    accepted_delivery_id uuid,
    cleared_at timestamptz,
    CHECK ((review_mode='single')=(reviewer_count=1)),
    CHECK ((state IN ('accepted','canceled'))=(closed_at IS NOT NULL)),
    CHECK ((state='accepted')=(accepted_delivery_id IS NOT NULL)),
    CHECK (body_until IS NULL OR hold_until IS NULL OR body_until<=hold_until)
);
CREATE INDEX work_items_owner_open ON public.work_items(owner_id,state) WHERE closed_at IS NULL;
CREATE INDEX work_items_due ON public.work_items(draft_until) WHERE state='draft';
CREATE INDEX work_items_cleanup ON public.work_items(body_until,hold_until);
CREATE INDEX work_items_frozen ON public.work_items(frozen_at) WHERE frozen_at IS NOT NULL AND closed_at IS NULL;
CREATE TABLE public.work_creations (
    create_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id uuid NOT NULL,
    epoch bigint NOT NULL,
    canonical_version int NOT NULL DEFAULT 1,
    initial_fingerprint text,
    item_id uuid UNIQUE REFERENCES public.work_items(id) ON DELETE CASCADE,
    created_at timestamptz NOT NULL,
    deadline timestamptz NOT NULL,
    CHECK(item_id IS NOT NULL OR initial_fingerprint IS NULL)
);
CREATE INDEX work_creations_owner ON public.work_creations(user_id,epoch,created_at DESC);
CREATE TABLE public.work_terms (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL REFERENCES public.work_items(id) ON DELETE CASCADE,
    slot text NOT NULL CHECK(slot IN ('O','L','R1','R2','R3','R4','R5')),
    user_id uuid NOT NULL,
    epoch bigint NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    term_code text NOT NULL UNIQUE,
    person_ref text NOT NULL,
    term_ref uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    ended_at timestamptz,
    reason text,
    from_seq bigint NOT NULL,
    to_seq bigint,
    UNIQUE (item_id,id),
    UNIQUE (item_id,id,slot,person_ref),
    CHECK ((version=1 AND ended_at IS NULL AND to_seq IS NULL) OR
           (version=2 AND ended_at IS NOT NULL AND to_seq IS NOT NULL AND to_seq>=from_seq))
);
CREATE UNIQUE INDEX work_terms_one_owner ON public.work_terms(item_id) WHERE slot='O';
CREATE UNIQUE INDEX work_terms_one_live_slot ON public.work_terms(item_id,slot) WHERE ended_at IS NULL;
CREATE UNIQUE INDEX work_terms_one_live_person ON public.work_terms(item_id,user_id) WHERE ended_at IS NULL AND slot<>'O';
CREATE INDEX work_terms_mine ON public.work_terms(user_id,epoch,item_id) WHERE ended_at IS NULL;
CREATE INDEX work_terms_prior_leads ON public.work_terms(item_id,user_id) WHERE slot='L';
CREATE TABLE public.work_offers (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL REFERENCES public.work_items(id) ON DELETE CASCADE,
    slot text NOT NULL CHECK(slot IN ('L','R1','R2','R3','R4','R5')),
    owner_term uuid NOT NULL,
    incumbent uuid,
    version bigint NOT NULL DEFAULT 1 CHECK(version>0),
    stage text NOT NULL CHECK(stage IN ('issued','applied','verified','accepted','declined','revoked','expired','superseded','role_conflict','account_lost','item_closed','mode_closed')),
    applicant_id uuid,
    applicant_epoch bigint,
    invite_epoch bigint NOT NULL,
    closure_ref text NOT NULL UNIQUE DEFAULT gen_random_uuid()::text,
    token_digest text UNIQUE,
    check_code text,
    reason text NOT NULL,
    handover text,
    accepted_term uuid,
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    closed_at timestamptz,
    FOREIGN KEY(item_id,owner_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,incumbent) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,accepted_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    UNIQUE (item_id,id),
    CHECK ((stage IN ('issued','applied','verified'))=(closed_at IS NULL)),
    CHECK ((stage='issued')=(token_digest IS NOT NULL)),
    CHECK ((stage='applied')=(check_code IS NOT NULL)),
    CHECK ((applicant_id IS NULL)=(applicant_epoch IS NULL)),
    CHECK (stage NOT IN ('applied','verified','accepted') OR applicant_id IS NOT NULL),
    CHECK ((stage='accepted')=(accepted_term IS NOT NULL)),
    CHECK (expires_at>created_at AND expires_at<=created_at+interval '168 hours')
);
CREATE UNIQUE INDEX work_offers_live ON public.work_offers(item_id,slot) WHERE closed_at IS NULL;
CREATE INDEX work_offers_mine ON public.work_offers(applicant_id,applicant_epoch,created_at DESC);
CREATE INDEX work_offers_expiry ON public.work_offers(expires_at) WHERE closed_at IS NULL;
CREATE TABLE public.work_blockers (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL REFERENCES public.work_items(id) ON DELETE CASCADE,
    owner_term uuid NOT NULL,
    lead_term uuid NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    kind text NOT NULL CHECK(kind IN ('access','material','execution','other')),
    mode text NOT NULL CHECK(mode IN ('record','ask_owner')),
    state text NOT NULL CHECK(state IN ('open','answered','closed')),
    text text NOT NULL,
    answer text,
    reason text,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    FOREIGN KEY(item_id,owner_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,lead_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    CHECK(state<>'answered' OR (mode='ask_owner' AND answer IS NOT NULL)),
    CHECK((state='closed')=(reason IS NOT NULL))
);
CREATE UNIQUE INDEX work_blockers_live ON public.work_blockers(item_id) WHERE state<>'closed';
CREATE TABLE public.work_previews (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL REFERENCES public.work_items(id) ON DELETE CASCADE,
    lead_term uuid NOT NULL,
    revision bigint NOT NULL,
    mode_epoch bigint NOT NULL,
    bindings text NOT NULL,
    expires_at timestamptz NOT NULL,
    used_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY(item_id,lead_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE
);
CREATE INDEX work_previews_expiry ON public.work_previews(expires_at);
CREATE INDEX work_previews_lead ON public.work_previews(lead_term,item_id) WHERE used_at IS NULL;
CREATE TABLE public.work_deliveries (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL REFERENCES public.work_items(id) ON DELETE CASCADE,
    version bigint NOT NULL CHECK(version>0),
    lead_term uuid NOT NULL,
    brief_ref text,
    summary text,
    findings jsonb,
    manifest_ref text,
    receipt_ref text NOT NULL UNIQUE,
    source_fact jsonb,
    files jsonb,
    contributions jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(item_id,id),
    UNIQUE(item_id,version),
    FOREIGN KEY(item_id,lead_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE
);
ALTER TABLE public.work_items ADD CONSTRAINT work_items_accepted_delivery
    FOREIGN KEY(id,accepted_delivery_id) REFERENCES public.work_deliveries(item_id,id) DEFERRABLE INITIALLY DEFERRED;
CREATE TABLE public.work_recipients (
    item_id uuid NOT NULL,
    delivery_id uuid NOT NULL,
    term_id uuid NOT NULL,
    slot text NOT NULL,
    person_ref text NOT NULL,
    PRIMARY KEY(delivery_id,term_id),
    UNIQUE(delivery_id,slot),
    FOREIGN KEY(item_id,delivery_id) REFERENCES public.work_deliveries(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,term_id,slot,person_ref) REFERENCES public.work_terms(item_id,id,slot,person_ref) ON DELETE CASCADE
);
CREATE INDEX work_recipient_history ON public.work_recipients(term_id,delivery_id);
CREATE TABLE public.work_sources (
    delivery_id uuid PRIMARY KEY,
    item_id uuid NOT NULL,
    run_id uuid NOT NULL REFERENCES public.work_run_origins(run_id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,delivery_id) REFERENCES public.work_deliveries(item_id,id) ON DELETE CASCADE
);
CREATE INDEX work_source_origin ON public.work_sources(run_id);
CREATE TABLE public.work_reviews (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL,
    delivery_id uuid NOT NULL UNIQUE,
    lead_term uuid NOT NULL,
    reviewer_term uuid,
    review_mode text NOT NULL CHECK(review_mode IN ('single','unanimous')),
    status text NOT NULL CHECK(status IN ('pending','accepted','changes_requested','void')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    closed_at timestamptz,
    void_reason text,
    UNIQUE(item_id,id),
    FOREIGN KEY(item_id,delivery_id) REFERENCES public.work_deliveries(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(delivery_id,lead_term) REFERENCES public.work_recipients(delivery_id,term_id) DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY(delivery_id,reviewer_term) REFERENCES public.work_recipients(delivery_id,term_id) DEFERRABLE INITIALLY DEFERRED,
    CHECK((review_mode='single')=(reviewer_term IS NOT NULL)),
    CHECK((status='pending')=(closed_at IS NULL)),
    CHECK((status='void')=(void_reason IS NOT NULL))
);
CREATE UNIQUE INDEX work_pending_review ON public.work_reviews(item_id) WHERE status='pending';
CREATE UNIQUE INDEX work_accepted_review ON public.work_reviews(item_id) WHERE status='accepted';
CREATE TABLE public.work_decisions (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL,
    review_id uuid NOT NULL UNIQUE,
    actor_term uuid NOT NULL,
    seq bigint NOT NULL,
    outcome text NOT NULL CHECK(outcome IN ('accepted','changes_requested')),
    criterion_ids jsonb,
    reason text,
    decided_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    decision_ref text NOT NULL UNIQUE,
    FOREIGN KEY(item_id,review_id) REFERENCES public.work_reviews(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,actor_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE
);
CREATE TABLE public.review_rounds (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL,
    review_id uuid NOT NULL UNIQUE,
    round_ref text NOT NULL,
    set_ref text NOT NULL,
    FOREIGN KEY(item_id,review_id) REFERENCES public.work_reviews(item_id,id) ON DELETE CASCADE
);
CREATE TABLE public.round_members (
    round_id uuid NOT NULL REFERENCES public.review_rounds(id) ON DELETE CASCADE,
    slot text NOT NULL CHECK(slot IN ('R1','R2','R3','R4','R5')),
    term_id uuid NOT NULL REFERENCES public.work_terms(id) ON DELETE CASCADE,
    user_id uuid NOT NULL,
    epoch bigint NOT NULL,
    seat_version bigint NOT NULL DEFAULT 1 CHECK(seat_version IN (1,2)),
    PRIMARY KEY(round_id,slot),
    UNIQUE(round_id,term_id),
    UNIQUE(round_id,user_id)
);
CREATE TABLE public.review_votes (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    round_id uuid NOT NULL,
    seat_term uuid NOT NULL,
    outcome text NOT NULL CHECK(outcome IN ('accepted','changes_requested')),
    criterion_ids jsonb,
    reason text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(round_id,seat_term),
    UNIQUE(round_id,id),
    FOREIGN KEY(round_id,seat_term) REFERENCES public.round_members(round_id,term_id) ON DELETE CASCADE
);
CREATE TABLE public.round_results (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    round_id uuid NOT NULL UNIQUE,
    verdict text NOT NULL CHECK(verdict IN ('accepted','changes_requested')),
    decisive_vote uuid NOT NULL,
    decided_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    decision_ref text NOT NULL UNIQUE,
    FOREIGN KEY(round_id,decisive_vote) REFERENCES public.review_votes(round_id,id) ON DELETE CASCADE
);
CREATE TABLE public.work_events (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL REFERENCES public.work_items(id) ON DELETE CASCADE,
    seq bigint NOT NULL,
    kind text NOT NULL,
    term_id uuid,
    delivery_id uuid,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(item_id,seq),
    FOREIGN KEY(item_id,term_id) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,delivery_id) REFERENCES public.work_deliveries(item_id,id) ON DELETE CASCADE
);
CREATE TABLE public.work_operations (
    op_ref uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    realm text NOT NULL CHECK(realm IN ('work','access')),
    user_id uuid NOT NULL,
    epoch bigint NOT NULL,
    intent_id text NOT NULL,
    kind text NOT NULL,
    target jsonb NOT NULL,
    condition text,
    item_id uuid,
    term_id uuid,
    create_id uuid,
    key_digest text NOT NULL UNIQUE,
    fingerprint text NOT NULL,
    mode_epoch bigint NOT NULL,
    incarnation bigint NOT NULL,
    state text NOT NULL DEFAULT 'open' CHECK(state IN ('open','committed','rejected','closed_unused')),
    issued_at timestamptz NOT NULL,
    admit_until timestamptz NOT NULL,
    retain_until timestamptz NOT NULL,
    result jsonb,
    status integer,
    reason text,
    reserved boolean NOT NULL DEFAULT false,
    UNIQUE(realm,user_id,epoch,intent_id),
    CHECK(issued_at<admit_until AND admit_until<=retain_until),
    CHECK((state='committed')=(result IS NOT NULL))
);
CREATE INDEX work_operations_recent ON public.work_operations(user_id,epoch,realm,issued_at DESC,op_ref DESC);
CREATE INDEX work_operations_scope ON public.work_operations(item_id,term_id);
CREATE INDEX work_operations_retention ON public.work_operations(retain_until);
CREATE INDEX work_operations_created ON public.work_operations(create_id) WHERE create_id IS NOT NULL;
CREATE UNIQUE INDEX work_operations_reserved ON public.work_operations(user_id,epoch,realm,kind,target) WHERE reserved AND state='open';
CREATE TABLE public.work_limits (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    scope text NOT NULL,
    subject uuid NOT NULL,
    at timestamptz NOT NULL
);
CREATE INDEX work_limit_window ON public.work_limits(scope,subject,at);
CREATE TABLE public.work_usage (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid REFERENCES public.work_items(id) ON DELETE CASCADE,
    user_id uuid NOT NULL,
    op_ref uuid UNIQUE,
    bytes bigint NOT NULL CHECK(bytes>=0),
    reserved boolean NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX work_usage_actor ON public.work_usage(user_id,reserved);
CREATE INDEX work_usage_item ON public.work_usage(item_id,reserved);
CREATE TABLE public.work_snapshots (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id uuid NOT NULL,
    epoch bigint NOT NULL,
    query_digest text NOT NULL,
    item_refs jsonb NOT NULL,
    incarnation bigint NOT NULL,
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL
);
CREATE INDEX work_snapshots_mine ON public.work_snapshots(user_id,epoch,expires_at);
CREATE TABLE public.work_deletion_jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    medium text NOT NULL,
    locator uuid,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    next_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    attempts bigint NOT NULL DEFAULT 0,
    completed_at timestamptz,
    receipt text
);
CREATE INDEX work_cleanup_jobs ON public.work_deletion_jobs(next_at) WHERE completed_at IS NULL;

CREATE FUNCTION public.work_mode_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    restored boolean;
    changed boolean;
BEGIN
    IF NEW.deployment<>OLD.deployment OR NEW.incarnation<OLD.incarnation THEN
        RAISE EXCEPTION 'invalid collaboration generation';
    END IF;
    restored:=NEW.incarnation<>OLD.incarnation;
    changed:=restored OR (NEW.mode,NEW.sources_enabled,NEW.p1_sources_enabled,NEW.notices_enabled,NEW.extensions,NEW.verified)
        IS DISTINCT FROM (OLD.mode,OLD.sources_enabled,OLD.p1_sources_enabled,OLD.notices_enabled,OLD.extensions,OLD.verified);
    NEW.mode_epoch:=OLD.mode_epoch+changed::int;
    NEW.control_epoch:=OLD.control_epoch+(restored OR NEW.verified<>OLD.verified)::int;
    NEW.invite_epoch:=OLD.invite_epoch+(restored OR (OLD.mode='on' AND NEW.mode<>'on') OR (NEW.mode='blocked' AND OLD.mode<>'blocked'))::int;
    IF changed THEN
        NEW.updated_at:=clock_timestamp();
        UPDATE public.work_operations SET state='closed_unused',reason=CASE WHEN restored THEN 'restored' ELSE 'mode_changed' END
            WHERE state='open' AND (realm='work' OR restored OR NEW.verified<>OLD.verified);
        DELETE FROM public.work_previews;
        DELETE FROM public.work_snapshots;
        IF restored THEN
            DELETE FROM public.work_run_origins;
        ELSIF OLD.p1_sources_enabled AND NOT NEW.p1_sources_enabled THEN
            DELETE FROM public.work_run_origins WHERE grant_id IS NOT NULL;
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_mode_guard BEFORE UPDATE ON public.work_mode
FOR EACH ROW EXECUTE FUNCTION public.work_mode_guard();
CREATE FUNCTION public.work_check_item() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    i public.work_items;
    uid uuid;
BEGIN
    IF TG_TABLE_NAME='work_items' THEN
        uid:=NEW.id;
    ELSIF TG_OP='DELETE' THEN
        uid:=OLD.item_id;
    ELSE
        uid:=NEW.item_id;
    END IF;
    SELECT * INTO i FROM public.work_items WHERE id=uid;
    IF NOT FOUND THEN RETURN NULL; END IF;
    IF (i.state='review')<>(EXISTS(SELECT 1 FROM public.work_reviews WHERE item_id=uid AND status='pending'))
        OR (i.state='accepted')<>(EXISTS(SELECT 1 FROM public.work_reviews WHERE item_id=uid AND status='accepted'))
        OR (i.state='accepted' AND NOT EXISTS(SELECT 1 FROM public.work_reviews WHERE item_id=uid AND status='accepted' AND delivery_id=i.accepted_delivery_id))
    THEN RAISE EXCEPTION 'inconsistent work review status'; END IF;
    IF EXISTS(
        SELECT 1 FROM public.work_deliveries d
        LEFT JOIN public.work_reviews q ON q.delivery_id=d.id
        LEFT JOIN public.work_decisions a ON a.review_id=q.id
        LEFT JOIN public.review_rounds r ON r.review_id=q.id
        LEFT JOIN public.round_results v ON v.round_id=r.id
        WHERE d.item_id=uid AND (
            q.id IS NULL OR q.review_mode<>i.review_mode OR d.lead_term<>q.lead_term
            OR ((q.status IN ('accepted','changes_requested'))<>(a.id IS NOT NULL OR v.id IS NOT NULL))
            OR (q.review_mode='single' AND (r.id IS NOT NULL OR a.outcome<>q.status OR a.actor_term<>q.reviewer_term))
            OR (q.review_mode='unanimous' AND (r.id IS NULL OR a.id IS NOT NULL OR v.verdict<>q.status OR
                (SELECT count(*) FROM public.round_members WHERE round_id=r.id)<>i.reviewer_count OR
                (q.status='accepted' AND (SELECT count(*) FROM public.review_votes WHERE round_id=r.id AND outcome='accepted')<>i.reviewer_count)))
            OR (SELECT count(*) FROM public.work_recipients WHERE delivery_id=d.id)<>i.reviewer_count+2
            OR NOT EXISTS(SELECT 1 FROM public.work_recipients WHERE delivery_id=d.id AND slot='L' AND term_id=d.lead_term)
            OR NOT EXISTS(SELECT 1 FROM public.work_recipients WHERE delivery_id=d.id AND slot='O')
            OR (q.status='pending' AND EXISTS(SELECT 1 FROM public.work_recipients x JOIN public.work_terms t ON t.id=x.term_id
                WHERE x.delivery_id=d.id AND t.ended_at IS NOT NULL))
        )
    ) THEN RAISE EXCEPTION 'inconsistent work delivery'; END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER work_check_item AFTER INSERT OR UPDATE ON public.work_items
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_check_item();
CREATE CONSTRAINT TRIGGER work_check_review AFTER INSERT OR UPDATE OR DELETE ON public.work_reviews
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_check_item();
CREATE CONSTRAINT TRIGGER work_check_delivery AFTER INSERT OR UPDATE OR DELETE ON public.work_deliveries
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_check_item();
CREATE CONSTRAINT TRIGGER work_check_recipient AFTER INSERT OR UPDATE OR DELETE ON public.work_recipients
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_check_item();
CREATE CONSTRAINT TRIGGER work_check_decision AFTER INSERT OR UPDATE OR DELETE ON public.work_decisions
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_check_item();
REVOKE ALL ON FUNCTION public.work_check_item(),public.work_mode_guard(),public.work_sync_user(),public.work_guard_account() FROM PUBLIC;
COMMIT;
