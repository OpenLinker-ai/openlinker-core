BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='60s';
SET LOCAL search_path=pg_catalog,public;

CREATE TABLE public.work_source_policy (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    allowed boolean NOT NULL DEFAULT false,
    generation bigint NOT NULL DEFAULT 1 CHECK(generation>0),
    validity_seconds integer NOT NULL DEFAULT 2592000 CHECK(validity_seconds BETWEEN 1 AND 2592000),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO public.work_source_policy(singleton) VALUES(true);

CREATE FUNCTION public.work_source_policy_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='DELETE' OR NEW.generation<>OLD.generation THEN
        RAISE EXCEPTION 'source policy generation is maintained by the authority' USING ERRCODE='23514';
    END IF;
    IF (NEW.allowed,NEW.validity_seconds) IS DISTINCT FROM (OLD.allowed,OLD.validity_seconds) THEN
        NEW.generation:=OLD.generation+1;
        NEW.updated_at:=clock_timestamp();
    ELSE
        NEW.updated_at:=OLD.updated_at;
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER work_source_policy_guard BEFORE UPDATE OR DELETE ON public.work_source_policy
FOR EACH ROW EXECUTE FUNCTION public.work_source_policy_guard();

CREATE TABLE public.work_source_rights (
    source_ref uuid PRIMARY KEY,
    deployment uuid NOT NULL,
    session_id uuid NOT NULL,
    run_id uuid NOT NULL UNIQUE REFERENCES public.runs(id) ON DELETE CASCADE,
    author_id uuid NOT NULL,
    author_epoch bigint NOT NULL CHECK(author_epoch>0),
    member_generation bigint NOT NULL CHECK(member_generation>0),
    source_version bigint NOT NULL DEFAULT 1 CHECK(source_version>0),
    policy_generation bigint NOT NULL CHECK(policy_generation>0),
    revision bigint NOT NULL DEFAULT 1 CHECK(revision>0),
    direct boolean NOT NULL DEFAULT true CHECK(direct),
    allowed_field text NOT NULL DEFAULT 'message' CHECK(allowed_field='message'),
    transfer_scope text NOT NULL DEFAULT 'single_account' CHECK(transfer_scope='single_account'),
    basis text NOT NULL CHECK(basis IN ('owner','public','unlisted','grant')),
    grant_id uuid,
    grant_version bigint CHECK(grant_version>0),
    body_digest text CHECK(char_length(body_digest)=43),
    rule_version text NOT NULL CHECK(rule_version='lf-nfc-u17-v1'),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    changed_at timestamptz,
    revoked_at timestamptz,
    CHECK((basis='grant')=(grant_id IS NOT NULL) AND (basis='grant')=(grant_version IS NOT NULL)),
    CHECK(expires_at>created_at AND expires_at<=created_at+interval '720 hours'),
    CHECK(body_digest IS NOT NULL OR revoked_at IS NOT NULL OR changed_at IS NOT NULL),
    UNIQUE(deployment,source_ref,author_id,author_epoch,source_version,policy_generation),
    FOREIGN KEY(session_id,source_ref) REFERENCES public.work_session_turns(session_id,id) ON DELETE CASCADE
);
CREATE INDEX work_source_rights_author ON public.work_source_rights(author_id,author_epoch,created_at DESC,source_ref)
    WHERE revoked_at IS NULL AND changed_at IS NULL;
CREATE INDEX work_source_rights_expiry ON public.work_source_rights(expires_at,source_ref);
CREATE INDEX work_source_rights_grant ON public.work_source_rights(grant_id,grant_version) WHERE grant_id IS NOT NULL;

CREATE FUNCTION public.work_source_origin_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='UPDATE' THEN
        IF (to_jsonb(NEW)-ARRAY['revision','changed_at','revoked_at','body_digest'])
            IS DISTINCT FROM (to_jsonb(OLD)-ARRAY['revision','changed_at','revoked_at','body_digest'])
            OR NEW.revision<OLD.revision OR NEW.revision>OLD.revision+2
            OR OLD.changed_at IS NOT NULL AND NEW.changed_at IS DISTINCT FROM OLD.changed_at
            OR OLD.revoked_at IS NOT NULL AND NEW.revoked_at IS DISTINCT FROM OLD.revoked_at
            OR NEW.body_digest IS NOT NULL AND NEW.body_digest IS DISTINCT FROM OLD.body_digest THEN
            RAISE EXCEPTION 'immutable source identity' USING ERRCODE='23514';
        END IF;
        IF NEW.changed_at IS NOT NULL OR NEW.revoked_at IS NOT NULL THEN
            NEW.body_digest:=NULL;
        END IF;
        RETURN NEW;
    END IF;
    IF NOT EXISTS (
        SELECT FROM public.work_session_turns t
        JOIN public.work_sessions s ON s.id=t.session_id AND s.owner_id=t.executor_id AND s.reserved
        JOIN public.work_session_roots x ON x.session_id=s.id AND x.owner_id=s.owner_id AND x.root_context_id=s.root_context_id
        JOIN public.runs r ON r.id=t.run_id AND r.user_id=s.owner_id AND r.agent_id=s.agent_id
        JOIN public.run_authorization_basis b ON b.run_id=r.id
        JOIN public.a2a_context_mappings m ON m.run_id=r.id AND m.user_id=s.owner_id AND m.agent_id=s.agent_id AND m.root_context_id=s.root_context_id
        JOIN public.work_accounts a ON a.user_id=s.owner_id AND a.epoch=s.owner_epoch AND a.eligible AND a.pilot AND NOT a.erased
        JOIN public.work_source_policy p ON p.singleton AND p.allowed AND p.generation=NEW.policy_generation
        JOIN public.work_mode w ON w.singleton AND w.deployment=NEW.deployment AND w.ready AND w.verified AND w.mode='on'
        WHERE t.id=NEW.source_ref AND t.session_id=NEW.session_id AND t.run_id=NEW.run_id
          AND t.created_at>=transaction_timestamp() AND t.created_at>=p.updated_at
          AND t.executor_id=NEW.author_id AND s.owner_epoch=NEW.author_epoch AND s.state='active'
          AND NOT t.legacy AND num_nonnulls(t.proposal_id,t.proposal_version,t.proposer_id,t.confirmer_id,t.reference_id,t.resend_of)=0
          AND m.parent_run_id IS NULL AND m.caller_agent_id IS NULL AND m.source='a2a_protocol'
          AND r.source='web' AND r.replay_of_run_id IS NULL
          AND jsonb_typeof(r.input->'message')='string' AND r.input=jsonb_build_object('message',r.input->'message')
          AND b.basis=NEW.basis AND b.grant_id IS NOT DISTINCT FROM NEW.grant_id AND b.grant_version IS NOT DISTINCT FROM NEW.grant_version
          AND w.extensions->>'sessions'='on' AND NEW.expires_at<=NEW.created_at+make_interval(secs=>p.validity_seconds)
    ) THEN
        RAISE EXCEPTION 'source must be an authorized direct turn in this transaction' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER work_source_origin_guard BEFORE INSERT OR UPDATE ON public.work_source_rights
FOR EACH ROW EXECUTE FUNCTION public.work_source_origin_guard();

CREATE FUNCTION public.work_source_edit() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    UPDATE public.work_source_rights SET changed_at=coalesce(changed_at,clock_timestamp()),
        revoked_at=CASE WHEN jsonb_typeof(NEW.input->'message')='string' AND btrim(NEW.input->>'message')<>''
          AND NEW.input=jsonb_build_object('message',NEW.input->'message') THEN NULL ELSE clock_timestamp() END
    WHERE run_id=OLD.id AND revoked_at IS NULL;
    RETURN NULL;
END
$$;
CREATE TRIGGER work_source_edit AFTER UPDATE OF input ON public.runs
FOR EACH ROW WHEN (OLD.input IS DISTINCT FROM NEW.input) EXECUTE FUNCTION public.work_source_edit();

CREATE TABLE public.work_source_declarations (
    id uuid PRIMARY KEY,
    deployment uuid NOT NULL,
    source_ref uuid NOT NULL,
    source_version bigint NOT NULL CHECK(source_version>0),
    author_id uuid NOT NULL,
    author_epoch bigint NOT NULL CHECK(author_epoch>0),
    policy_generation bigint NOT NULL CHECK(policy_generation>0),
    statement_ref text NOT NULL CHECK(char_length(statement_ref)=43),
    revision bigint NOT NULL CHECK(revision>0),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL CHECK(expires_at>created_at),
    revoked_at timestamptz,
    UNIQUE(deployment,id,author_id,author_epoch),
    FOREIGN KEY(deployment,source_ref,author_id,author_epoch,source_version,policy_generation)
        REFERENCES public.work_source_rights(deployment,source_ref,author_id,author_epoch,source_version,policy_generation) ON DELETE CASCADE
);
CREATE UNIQUE INDEX work_source_declarations_active ON public.work_source_declarations(source_ref,author_id,author_epoch,source_version,policy_generation)
    WHERE revoked_at IS NULL;
CREATE INDEX work_source_declarations_mine ON public.work_source_declarations(author_id,author_epoch,created_at DESC,id) WHERE revoked_at IS NULL;
CREATE INDEX work_source_declarations_due ON public.work_source_declarations(expires_at,id);

CREATE TABLE public.work_share_invitations (
    id uuid PRIMARY KEY,
    deployment uuid NOT NULL,
    author_id uuid NOT NULL,
    author_epoch bigint NOT NULL CHECK(author_epoch>0),
    member_generation bigint NOT NULL CHECK(member_generation>0),
    policy_generation bigint NOT NULL CHECK(policy_generation>0),
    feature_generation bigint NOT NULL CHECK(feature_generation>0),
    incarnation bigint NOT NULL CHECK(incarnation>0),
    revision bigint NOT NULL DEFAULT 1 CHECK(revision BETWEEN 1 AND 3),
    state text NOT NULL DEFAULT 'issued' CHECK(state IN ('issued','pending','created','closed','expired')),
    code_digest text UNIQUE CHECK(char_length(code_digest)=43),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    closed_at timestamptz,
    UNIQUE(deployment,id,author_id,author_epoch),
    CHECK((state='issued')=(code_digest IS NOT NULL)),
    CHECK((state IN ('created','closed','expired'))=(closed_at IS NOT NULL)),
    CHECK(expires_at>created_at AND expires_at<=created_at+interval '24 hours')
);
CREATE INDEX work_share_invitations_mine ON public.work_share_invitations(author_id,author_epoch,created_at DESC,id);
CREATE INDEX work_share_invitations_due ON public.work_share_invitations(expires_at,id) WHERE closed_at IS NULL;
CREATE INDEX work_share_invitations_retention ON public.work_share_invitations(closed_at,id) WHERE closed_at IS NOT NULL;

CREATE TABLE public.work_share_applications (
    id uuid PRIMARY KEY,
    deployment uuid NOT NULL,
    invitation_id uuid NOT NULL UNIQUE,
    author_id uuid NOT NULL,
    author_epoch bigint NOT NULL CHECK(author_epoch>0),
    recipient_id uuid NOT NULL CHECK(recipient_id<>author_id),
    recipient_epoch bigint NOT NULL CHECK(recipient_epoch>0),
    member_generation bigint NOT NULL CHECK(member_generation>0),
    revision bigint NOT NULL DEFAULT 1 CHECK(revision BETWEEN 1 AND 2),
    created_at timestamptz NOT NULL,
    UNIQUE(deployment,id,author_id,author_epoch,recipient_id,recipient_epoch),
    FOREIGN KEY(deployment,invitation_id,author_id,author_epoch)
        REFERENCES public.work_share_invitations(deployment,id,author_id,author_epoch) ON DELETE CASCADE
);
CREATE INDEX work_share_applications_mine ON public.work_share_applications(recipient_id,recipient_epoch,created_at DESC,id);

CREATE TABLE public.work_share_previews (
    id uuid PRIMARY KEY,
    deployment uuid NOT NULL,
    author_id uuid NOT NULL,
    author_epoch bigint NOT NULL CHECK(author_epoch>0),
    recipient_id uuid NOT NULL CHECK(recipient_id<>author_id),
    recipient_epoch bigint NOT NULL CHECK(recipient_epoch>0),
    display_revision bigint NOT NULL CHECK(display_revision>0),
    application_id uuid NOT NULL,
    declaration_id uuid NOT NULL,
    incarnation bigint NOT NULL CHECK(incarnation>0),
    feature_generation bigint NOT NULL CHECK(feature_generation>0),
    selection jsonb NOT NULL CHECK(jsonb_typeof(selection)='object'),
    mask jsonb NOT NULL CHECK(jsonb_typeof(mask)='array'),
    rule_version text NOT NULL CHECK(rule_version='lf-nfc-u17-v1'),
    binding text NOT NULL CHECK(char_length(binding)=43),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    snapshot_until timestamptz NOT NULL,
    CHECK(expires_at>created_at AND expires_at<=created_at+interval '5 minutes'),
    CHECK(snapshot_until>=expires_at AND snapshot_until<=created_at+interval '168 hours'),
    FOREIGN KEY(deployment,application_id,author_id,author_epoch,recipient_id,recipient_epoch)
        REFERENCES public.work_share_applications(deployment,id,author_id,author_epoch,recipient_id,recipient_epoch) ON DELETE CASCADE,
    FOREIGN KEY(deployment,declaration_id,author_id,author_epoch)
        REFERENCES public.work_source_declarations(deployment,id,author_id,author_epoch) ON DELETE CASCADE
);
CREATE INDEX work_share_previews_due ON public.work_share_previews(expires_at,id);
CREATE INDEX work_share_previews_by_application ON public.work_share_previews(application_id,id);
CREATE INDEX work_share_previews_by_source ON public.work_share_previews(declaration_id,id);
CREATE INDEX work_share_previews_author ON public.work_share_previews(author_id,author_epoch,expires_at);

CREATE TABLE public.work_share_snapshots (
    id uuid PRIMARY KEY,
    deployment uuid NOT NULL,
    author_id uuid NOT NULL,
    author_epoch bigint NOT NULL CHECK(author_epoch>0),
    recipient_id uuid NOT NULL CHECK(recipient_id<>author_id),
    recipient_epoch bigint NOT NULL CHECK(recipient_epoch>0),
    application_id uuid NOT NULL UNIQUE,
    declaration_id uuid NOT NULL,
    preview_id uuid NOT NULL UNIQUE,
    operation_id uuid NOT NULL UNIQUE,
    revision bigint NOT NULL DEFAULT 1 CHECK(revision BETWEEN 1 AND 2),
    medium_ref uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    body text,
    body_bytes integer NOT NULL CHECK(body_bytes BETWEEN 0 AND 16384 AND body_bytes=coalesce(octet_length(body),0)),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    closed_at timestamptz,
    end_reason text CHECK(end_reason IN ('revoked','dismissed','expired','lost')),
    CHECK(expires_at>created_at AND expires_at<=created_at+interval '168 hours'),
    CHECK((closed_at IS NULL)=(body IS NOT NULL) AND (closed_at IS NULL)=(end_reason IS NULL)),
    CHECK(body IS NULL OR body_bytes>0 AND btrim(body)<>''),
    UNIQUE(id,recipient_id,recipient_epoch),
    FOREIGN KEY(deployment,application_id,author_id,author_epoch,recipient_id,recipient_epoch)
        REFERENCES public.work_share_applications(deployment,id,author_id,author_epoch,recipient_id,recipient_epoch) ON DELETE CASCADE,
    FOREIGN KEY(deployment,declaration_id,author_id,author_epoch)
        REFERENCES public.work_source_declarations(deployment,id,author_id,author_epoch) ON DELETE CASCADE
);
CREATE INDEX work_share_snapshots_by_declaration ON public.work_share_snapshots(declaration_id,id);
CREATE INDEX work_share_snapshots_author ON public.work_share_snapshots(author_id,author_epoch,created_at DESC,id);
CREATE INDEX work_share_snapshots_due ON public.work_share_snapshots(expires_at,id) WHERE closed_at IS NULL;
CREATE INDEX work_share_snapshots_retention ON public.work_share_snapshots(closed_at,id) WHERE closed_at IS NOT NULL;

CREATE TABLE public.work_share_recipients (
    snapshot_id uuid PRIMARY KEY,
    recipient_id uuid NOT NULL,
    recipient_epoch bigint NOT NULL CHECK(recipient_epoch>0),
    created_at timestamptz NOT NULL,
    FOREIGN KEY(snapshot_id,recipient_id,recipient_epoch)
        REFERENCES public.work_share_snapshots(id,recipient_id,recipient_epoch) ON DELETE CASCADE
);
CREATE INDEX work_share_recipients_mine ON public.work_share_recipients(recipient_id,recipient_epoch,created_at DESC,snapshot_id);
ALTER TABLE public.work_share_snapshots ADD CONSTRAINT work_share_recipient_required
    FOREIGN KEY(id) REFERENCES public.work_share_recipients(snapshot_id) DEFERRABLE INITIALLY DEFERRED;

CREATE FUNCTION public.work_share_freeze() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.closed_at IS NOT NULL OR NEW.revision<>1 OR NOT EXISTS (
            SELECT FROM public.work_share_previews p
            JOIN public.work_share_applications a ON a.id=p.application_id
            JOIN public.work_share_invitations i ON i.id=a.invitation_id AND i.state='pending'
            JOIN public.work_source_declarations d ON d.id=p.declaration_id AND d.revoked_at IS NULL
            JOIN public.work_source_rights r ON r.source_ref=d.source_ref AND r.revoked_at IS NULL AND r.changed_at IS NULL
            JOIN public.work_usage u ON u.op_ref=NEW.operation_id AND u.user_id=p.author_id AND NOT u.reserved
                AND u.item_id IS NULL AND u.bytes=NEW.body_bytes
            WHERE p.id=NEW.preview_id AND p.application_id=NEW.application_id AND p.declaration_id=NEW.declaration_id
              AND p.deployment=NEW.deployment AND p.author_id=NEW.author_id AND p.author_epoch=NEW.author_epoch
              AND p.recipient_id=NEW.recipient_id AND p.recipient_epoch=NEW.recipient_epoch
              AND p.expires_at>NEW.created_at AND i.expires_at>NEW.created_at AND p.snapshot_until=NEW.expires_at
              AND NEW.expires_at<=least(d.expires_at,r.expires_at)
        ) THEN
            RAISE EXCEPTION 'missing disclosure authority' USING ERRCODE='23514';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='UPDATE' AND (OLD.closed_at IS NOT NULL OR NEW.closed_at IS NULL OR NEW.revision<>OLD.revision+1
        OR (to_jsonb(NEW)-ARRAY['revision','body','body_bytes','closed_at','end_reason'])
         IS DISTINCT FROM (to_jsonb(OLD)-ARRAY['revision','body','body_bytes','closed_at','end_reason'])) THEN
        RAISE EXCEPTION 'immutable snapshot' USING ERRCODE='23514';
    END IF;
    IF OLD.body IS NOT NULL THEN
        INSERT INTO public.work_deletion_jobs(id,medium,completed_at,receipt)
            VALUES(OLD.medium_ref,'snapshot',clock_timestamp(),'deleted');
        DELETE FROM public.work_usage WHERE op_ref=OLD.operation_id AND user_id=OLD.author_id
            AND item_id IS NULL AND NOT reserved;
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER work_share_freeze BEFORE INSERT OR UPDATE OR DELETE ON public.work_share_snapshots
FOR EACH ROW EXECUTE FUNCTION public.work_share_freeze();

CREATE FUNCTION public.work_share_transition() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_TABLE_NAME='work_share_invitations' THEN
        IF (to_jsonb(NEW)-ARRAY['revision','state','closed_at','code_digest'])
            IS DISTINCT FROM (to_jsonb(OLD)-ARRAY['revision','state','closed_at','code_digest'])
            OR NEW.revision<>OLD.revision+1 OR NEW.state='issued' OR OLD.closed_at IS NOT NULL
            OR OLD.state='pending' AND NEW.state='pending' OR OLD.state='issued' AND NEW.state='created' THEN
            RAISE EXCEPTION 'invalid invitation transition' USING ERRCODE='23514';
        END IF;
    ELSIF TG_TABLE_NAME='work_share_applications' THEN
        IF to_jsonb(NEW)-'revision' IS DISTINCT FROM to_jsonb(OLD)-'revision' OR NEW.revision<>OLD.revision+1 THEN
            RAISE EXCEPTION 'immutable applicant' USING ERRCODE='23514';
        END IF;
    ELSIF TG_TABLE_NAME='work_source_declarations' THEN
        IF (to_jsonb(NEW)-ARRAY['revision','revoked_at']) IS DISTINCT FROM (to_jsonb(OLD)-ARRAY['revision','revoked_at'])
            OR OLD.revoked_at IS NOT NULL OR NEW.revoked_at IS NULL OR NEW.revision<>OLD.revision+1 THEN
            RAISE EXCEPTION 'immutable source declaration' USING ERRCODE='23514';
        END IF;
    ELSIF TG_TABLE_NAME='work_share_previews' THEN
        IF to_jsonb(NEW)-'expires_at' IS DISTINCT FROM to_jsonb(OLD)-'expires_at' OR NEW.expires_at>OLD.expires_at THEN
            RAISE EXCEPTION 'immutable preview' USING ERRCODE='23514';
        END IF;
    ELSE
        RAISE EXCEPTION 'immutable recipient' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER work_share_invitation_transition BEFORE UPDATE ON public.work_share_invitations
FOR EACH ROW EXECUTE FUNCTION public.work_share_transition();
CREATE TRIGGER work_share_applicant_transition BEFORE UPDATE ON public.work_share_applications
FOR EACH ROW EXECUTE FUNCTION public.work_share_transition();
CREATE TRIGGER work_share_declaration_transition BEFORE UPDATE ON public.work_source_declarations
FOR EACH ROW EXECUTE FUNCTION public.work_share_transition();
CREATE TRIGGER work_share_preview_transition BEFORE UPDATE ON public.work_share_previews
FOR EACH ROW EXECUTE FUNCTION public.work_share_transition();
CREATE TRIGGER work_share_recipient_transition BEFORE UPDATE ON public.work_share_recipients
FOR EACH ROW EXECUTE FUNCTION public.work_share_transition();

REVOKE ALL ON FUNCTION public.work_source_origin_guard(),public.work_source_policy_guard(),public.work_source_edit(),
    public.work_share_transition(),public.work_share_freeze() FROM PUBLIC;
COMMIT;
