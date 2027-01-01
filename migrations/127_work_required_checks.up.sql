BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';
SET LOCAL search_path = pg_catalog, public;

CREATE TABLE public.work_required_items (
    item_id uuid PRIMARY KEY REFERENCES public.work_items(id) ON DELETE CASCADE,
    group_id uuid NOT NULL UNIQUE,
    owner_term uuid NOT NULL,
    policy_binding text NOT NULL CHECK (policy_binding<>''),
    published_at timestamptz NOT NULL,
    UNIQUE(item_id,group_id),
    FOREIGN KEY(item_id,owner_term) REFERENCES public.work_terms(item_id,id) DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY(item_id,group_id) REFERENCES public.work_check_groups(item_id,id) DEFERRABLE INITIALLY DEFERRED
);

CREATE TABLE public.work_required_previews (
    preview_ref uuid PRIMARY KEY,
    item_id uuid NOT NULL REFERENCES public.work_items(id) ON DELETE CASCADE,
    owner_term uuid NOT NULL,
    actor uuid NOT NULL,
    epoch bigint NOT NULL CHECK (epoch>0),
    revision bigint NOT NULL CHECK (revision>0),
    generations text NOT NULL CHECK (generations<>''),
    binding text NOT NULL CHECK (binding<>''),
    settings jsonb NOT NULL CHECK (jsonb_typeof(settings)='object'),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    used_at timestamptz,
    FOREIGN KEY(item_id,owner_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    CHECK (expires_at>created_at AND expires_at<=created_at+interval '600 seconds'),
    CHECK (used_at IS NULL OR (used_at>=created_at AND used_at<expires_at))
);
CREATE INDEX work_required_previews_expiry ON public.work_required_previews(expires_at,preview_ref);
CREATE INDEX work_required_previews_actor ON public.work_required_previews(item_id,actor,epoch,revision,expires_at) WHERE used_at IS NULL;

CREATE TABLE public.work_required_eligibilities (
    eligibility_ref uuid PRIMARY KEY,
    item_id uuid NOT NULL,
    group_id uuid NOT NULL,
    offer_id uuid,
    lead_term uuid,
    accepted_term uuid,
    actor uuid NOT NULL,
    epoch bigint NOT NULL CHECK (epoch>0),
    revision bigint NOT NULL CHECK (revision>0),
    generations text NOT NULL CHECK (generations<>''),
    connection_ref uuid NOT NULL REFERENCES public.work_check_connections(id) ON DELETE CASCADE,
    binding text NOT NULL CHECK (binding<>''),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    used_at timestamptz,
    FOREIGN KEY(item_id,group_id) REFERENCES public.work_required_items(item_id,group_id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,offer_id) REFERENCES public.work_offers(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,lead_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,accepted_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    CHECK ((offer_id IS NULL)<>(lead_term IS NULL)),
    CHECK ((accepted_term IS NOT NULL)=(offer_id IS NOT NULL AND used_at IS NOT NULL)),
    CHECK (expires_at>created_at AND expires_at<=created_at+interval '300 seconds'),
    CHECK (used_at IS NULL OR (used_at>=created_at AND used_at<expires_at))
);
CREATE INDEX work_required_eligibility_expiry ON public.work_required_eligibilities(expires_at,eligibility_ref);
CREATE INDEX work_required_eligibility_actor ON public.work_required_eligibilities(item_id,actor,epoch,expires_at) WHERE used_at IS NULL;
CREATE UNIQUE INDEX work_required_eligibility_term ON public.work_required_eligibilities(accepted_term) WHERE accepted_term IS NOT NULL;

CREATE TABLE public.work_proof_guards (
    scope_id text PRIMARY KEY CHECK (scope_id ~ '^(local:(proof|disclosure):|external:)[A-Za-z0-9_-][A-Za-z0-9_.:-]{0,127}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE public.work_proof_sources (
    scope_id text PRIMARY KEY REFERENCES public.work_proof_guards(scope_id) ON DELETE CASCADE,
    external boolean NOT NULL,
    source_generation bigint NOT NULL DEFAULT 1 CHECK (source_generation>0),
    contiguous_seq bigint NOT NULL DEFAULT 0 CHECK (contiguous_seq>=0),
    covered_through timestamptz,
    gaps boolean NOT NULL DEFAULT false,
    last_observed_at timestamptz,
    next_check_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_generation bigint NOT NULL DEFAULT 1 CHECK (lease_generation>0),
    lease_until timestamptz,
    CHECK (external=(scope_id LIKE 'external:%')),
    CHECK (external OR (NOT gaps AND lease_until IS NULL)),
    CHECK (covered_through IS NULL OR (last_observed_at IS NOT NULL AND covered_through<=last_observed_at)),
    CHECK (NOT external OR gaps OR covered_through IS NOT NULL)
);
CREATE INDEX work_proof_sources_due ON public.work_proof_sources(next_check_at,scope_id) WHERE external;
CREATE INDEX work_proof_sources_lease ON public.work_proof_sources(lease_until,scope_id) WHERE lease_until IS NOT NULL;

CREATE TABLE public.work_proof_dependencies (
    proof_ref uuid NOT NULL REFERENCES public.work_regression_runs(proof_ref) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    scope_id text NOT NULL REFERENCES public.work_proof_guards(scope_id),
    registered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(proof_ref,scope_id)
);
CREATE INDEX work_proof_dependencies_scope ON public.work_proof_dependencies(scope_id,proof_ref);

CREATE TABLE public.work_proof_losses (
    scope_id text NOT NULL REFERENCES public.work_proof_guards(scope_id) ON DELETE CASCADE,
    source_generation bigint NOT NULL CHECK (source_generation>0),
    seq bigint NOT NULL CHECK (seq>0),
    proof_ref uuid,
    reason text NOT NULL CHECK (reason IN ('proof_revoked','proof_error','disclosure_revoked')),
    effective_at timestamptz NOT NULL,
    confirmed_at timestamptz NOT NULL,
    fact_order bigint NOT NULL DEFAULT (pg_current_xact_id()::text::bigint),
    applied_at timestamptz,
    PRIMARY KEY(scope_id,source_generation,seq),
    CHECK (confirmed_at>=effective_at AND (applied_at IS NULL OR applied_at>=confirmed_at))
);
CREATE INDEX work_proof_losses_pending ON public.work_proof_losses(confirmed_at,scope_id,source_generation,seq) WHERE applied_at IS NULL;
CREATE INDEX work_proof_losses_affected ON public.work_proof_losses(scope_id,proof_ref,effective_at);

CREATE TABLE public.work_protected_assemblies (
    draft_id uuid PRIMARY KEY,
    item_id uuid NOT NULL,
    group_id uuid NOT NULL,
    lead_term uuid NOT NULL,
    original_version bigint NOT NULL CHECK (original_version>0),
    content_rev bigint NOT NULL CHECK (content_rev BETWEEN 1 AND original_version),
    revision bigint NOT NULL CHECK (revision>=original_version),
    run_id uuid NOT NULL,
    proof_ref uuid NOT NULL,
    scopes text[] NOT NULL CHECK (cardinality(scopes) BETWEEN 2 AND 32),
    projection jsonb CHECK (jsonb_typeof(projection)='object'),
    binding text,
    submit_until timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    closed_at timestamptz,
    FOREIGN KEY(item_id,draft_id) REFERENCES public.assembly_drafts(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,lead_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,group_id) REFERENCES public.work_required_items(item_id,group_id) ON DELETE CASCADE,
    FOREIGN KEY(group_id,run_id,proof_ref) REFERENCES public.work_regression_runs(group_id,id,proof_ref) DEFERRABLE INITIALLY DEFERRED,
    CHECK ((closed_at IS NULL)=(projection IS NOT NULL) AND (closed_at IS NULL)=(binding IS NOT NULL))
);
CREATE INDEX work_protected_assemblies_item ON public.work_protected_assemblies(item_id,lead_term,draft_id) WHERE closed_at IS NULL;
CREATE INDEX work_protected_assemblies_proof ON public.work_protected_assemblies(proof_ref,item_id) WHERE closed_at IS NULL;
CREATE INDEX work_protected_assemblies_expiry ON public.work_protected_assemblies(submit_until,draft_id) WHERE closed_at IS NULL;

CREATE TABLE public.work_delivery_attestations (
    delivery_id uuid PRIMARY KEY,
    item_id uuid NOT NULL,
    version bigint NOT NULL CHECK (version>0),
    group_id uuid NOT NULL,
    run_id uuid NOT NULL,
    proof_ref uuid NOT NULL,
    manifest_version smallint NOT NULL CHECK (manifest_version=2),
    manifest_ref text,
    scopes text[] NOT NULL CHECK (cardinality(scopes) BETWEEN 2 AND 32),
    projection jsonb CHECK (jsonb_typeof(projection)='object'),
    binding text,
    proof_ended_at timestamptz NOT NULL,
    disclosed_at timestamptz NOT NULL,
    corrected_at timestamptz,
    cleared_at timestamptz,
    UNIQUE(item_id,delivery_id),
    UNIQUE(item_id,version),
    FOREIGN KEY(item_id,delivery_id) REFERENCES public.work_deliveries(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,group_id) REFERENCES public.work_required_items(item_id,group_id) ON DELETE CASCADE,
    FOREIGN KEY(group_id,run_id,proof_ref) REFERENCES public.work_regression_runs(group_id,id,proof_ref) DEFERRABLE INITIALLY DEFERRED,
    CHECK (disclosed_at>=proof_ended_at AND disclosed_at<proof_ended_at+interval '86400 seconds'),
    CHECK ((cleared_at IS NULL)=(projection IS NOT NULL) AND (cleared_at IS NULL)=(manifest_ref IS NOT NULL) AND (cleared_at IS NULL)=(binding IS NOT NULL))
);
CREATE INDEX work_delivery_attestations_proof ON public.work_delivery_attestations(proof_ref,item_id,version);
CREATE INDEX work_delivery_attestations_group ON public.work_delivery_attestations(group_id,proof_ref,version);

CREATE TABLE public.work_required_ballots (
    item_id uuid NOT NULL,
    delivery_id uuid NOT NULL,
    term_id uuid NOT NULL,
    vote_id uuid UNIQUE REFERENCES public.review_votes(id) ON DELETE CASCADE,
    decision_id uuid UNIQUE REFERENCES public.work_decisions(id) ON DELETE CASCADE,
    verified_at timestamptz NOT NULL,
    PRIMARY KEY(delivery_id,term_id),
    FOREIGN KEY(item_id,delivery_id) REFERENCES public.work_delivery_attestations(item_id,delivery_id) ON DELETE CASCADE,
    FOREIGN KEY(delivery_id,term_id) REFERENCES public.work_recipients(delivery_id,term_id) ON DELETE CASCADE,
    CHECK ((vote_id IS NULL)<>(decision_id IS NULL))
);

CREATE FUNCTION public.work_validate_required_write() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    subject uuid;
    covered boolean;
BEGIN
    IF TG_TABLE_NAME='review_votes' THEN
        SELECT item_id INTO subject FROM public.review_rounds WHERE id=NEW.round_id;
    ELSE
        subject:=NEW.item_id;
    END IF;
    IF NOT EXISTS(SELECT 1 FROM public.work_required_items WHERE item_id=subject) THEN
        RETURN NULL;
    END IF;
    IF TG_TABLE_NAME='work_terms' THEN
        covered:=NEW.slot<>'L' OR EXISTS(SELECT 1 FROM public.work_required_eligibilities WHERE item_id=subject AND accepted_term=NEW.id)
            OR EXISTS(SELECT 1 FROM public.work_items WHERE id=subject AND mode='self' AND owner_id=NEW.user_id AND published_at=NEW.started_at);
    ELSIF TG_TABLE_NAME='assembly_drafts' THEN
        covered:=EXISTS(SELECT 1 FROM public.work_protected_assemblies WHERE item_id=subject AND draft_id=NEW.id AND original_version=NEW.version);
    ELSIF TG_TABLE_NAME='work_deliveries' THEN
        covered:=EXISTS(SELECT 1 FROM public.work_delivery_attestations WHERE item_id=subject AND delivery_id=NEW.id AND version=NEW.version AND manifest_ref=NEW.manifest_ref);
    ELSIF TG_TABLE_NAME='work_decisions' THEN
        covered:=EXISTS(SELECT 1 FROM public.work_required_ballots WHERE item_id=subject AND decision_id=NEW.id AND term_id=NEW.actor_term);
    ELSIF TG_TABLE_NAME='review_votes' THEN
        covered:=EXISTS(SELECT 1 FROM public.work_required_ballots WHERE item_id=subject AND vote_id=NEW.id AND term_id=NEW.seat_term);
    END IF;
    IF NOT COALESCE(covered,false) THEN
        RAISE EXCEPTION 'required checks unavailable' USING ERRCODE='P1271';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER work_required_lead AFTER INSERT ON public.work_terms DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.slot='L') EXECUTE FUNCTION public.work_validate_required_write();
CREATE CONSTRAINT TRIGGER work_required_assembly AFTER INSERT ON public.assembly_drafts DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_validate_required_write();
CREATE CONSTRAINT TRIGGER work_required_delivery AFTER INSERT ON public.work_deliveries DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_validate_required_write();
CREATE CONSTRAINT TRIGGER work_required_decision AFTER INSERT ON public.work_decisions DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_validate_required_write();
CREATE CONSTRAINT TRIGGER work_required_vote AFTER INSERT ON public.review_votes DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_validate_required_write();

CREATE FUNCTION public.work_required_assembly_version() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_TABLE_NAME='inclusions' THEN
        UPDATE public.work_protected_assemblies SET revision=revision+1,updated_at=clock_timestamp()
        WHERE item_id=NEW.item_id AND draft_id=NEW.draft_id AND closed_at IS NULL;
    ELSIF NEW.closed_at IS NOT NULL THEN
        UPDATE public.work_protected_assemblies SET revision=revision+1,original_version=NEW.version,updated_at=clock_timestamp(),
            closed_at=NEW.closed_at,projection=NULL,binding=NULL WHERE draft_id=NEW.id AND closed_at IS NULL;
    ELSIF NEW.version<>OLD.version THEN
        UPDATE public.work_protected_assemblies SET revision=revision+1,original_version=NEW.version,content_rev=NEW.content_rev,updated_at=clock_timestamp()
        WHERE draft_id=NEW.id AND closed_at IS NULL;
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_required_assembly_revision AFTER UPDATE OF version,closed_at ON public.assembly_drafts FOR EACH ROW EXECUTE FUNCTION public.work_required_assembly_version();
CREATE TRIGGER work_required_inclusion_revision AFTER UPDATE OF version ON public.inclusions FOR EACH ROW
    WHEN (NEW.version<>OLD.version AND NEW.state IN ('proposed','agreed','declined','revoked','expired')) EXECUTE FUNCTION public.work_required_assembly_version();
COMMIT;
