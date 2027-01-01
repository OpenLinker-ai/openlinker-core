BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';
SET LOCAL search_path=pg_catalog,public;

CREATE TABLE public.runtime_delegation_queue (
    deployment_id text PRIMARY KEY REFERENCES public.runtime_delegation_policy(deployment_id),
    last_actor_id uuid REFERENCES public.users(id),
    granted_at timestamptz
);

CREATE TABLE public.runtime_delegation_batches (
    batch_ref uuid PRIMARY KEY,
    preview_ref uuid NOT NULL UNIQUE REFERENCES public.runtime_delegation_authorizations(preview_ref),
    authorization_ref uuid NOT NULL UNIQUE,
    parent_run_id uuid NOT NULL UNIQUE,
    parent_attempt_id uuid NOT NULL UNIQUE,
    request_key_hash bytea NOT NULL CHECK(octet_length(request_key_hash)=32),
    request_hash bytea NOT NULL CHECK(octet_length(request_hash)=32),
    state text NOT NULL DEFAULT 'reserved' CHECK(state IN ('reserved','running','stopping','succeeded','failed','canceled')),
    revision bigint NOT NULL DEFAULT 1 CHECK(revision>0),
    reserved_at timestamptz NOT NULL,
    admit_by timestamptz NOT NULL CHECK(admit_by>reserved_at AND admit_by<=reserved_at+interval '60 seconds'),
    finish_by timestamptz NOT NULL CHECK(finish_by>=admit_by),
    first_admitted_at timestamptz,
    sealed_at timestamptz,
    seal_reason text CHECK(seal_reason IN ('revoked','parent_lost','parent_failed','admission_timeout','join_timeout','finish_timeout','denied')),
    finished_at timestamptz,
    checked_at timestamptz,
    FOREIGN KEY(authorization_ref,parent_run_id,parent_attempt_id) REFERENCES public.runtime_delegation_authorizations(authorization_ref,parent_run_id,parent_attempt_id),
    UNIQUE(batch_ref,preview_ref),
    UNIQUE(batch_ref,parent_run_id,parent_attempt_id),
    CHECK((sealed_at IS NULL)=(seal_reason IS NULL)),
    CHECK((state IN ('succeeded','failed','canceled'))=(finished_at IS NOT NULL))
);
CREATE INDEX runtime_delegation_queue_idx ON public.runtime_delegation_batches(reserved_at,batch_ref) WHERE finished_at IS NULL;
CREATE INDEX runtime_delegation_recheck_idx ON public.runtime_delegation_batches(checked_at NULLS FIRST,batch_ref) WHERE finished_at IS NULL;
CREATE INDEX runtime_delegation_admission_idx ON public.runtime_delegation_batches(admit_by) WHERE first_admitted_at IS NULL AND finished_at IS NULL;

CREATE TABLE public.runtime_delegation_waiters (
    wait_ref uuid PRIMARY KEY,
    batch_ref uuid NOT NULL REFERENCES public.runtime_delegation_batches(batch_ref),
    attachment_id uuid NOT NULL REFERENCES public.runtime_session_attachments(id),
    checked_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL CHECK(expires_at>checked_at AND expires_at<=checked_at+interval '1 second')
);
CREATE INDEX runtime_delegation_waiters_idx ON public.runtime_delegation_waiters(batch_ref,expires_at);
CREATE INDEX runtime_delegation_waiters_due_idx ON public.runtime_delegation_waiters(expires_at);

CREATE TABLE public.runtime_delegation_capacity (
    work_ref uuid PRIMARY KEY,
    deployment_id text NOT NULL,
    actor_id uuid NOT NULL REFERENCES public.users(id),
    parent_run_id uuid NOT NULL REFERENCES public.runs(id),
    parent_attempt_id uuid NOT NULL REFERENCES public.run_attempts(id),
    kind text NOT NULL CHECK(kind IN ('single','group','slot')),
    key_hash bytea NOT NULL CHECK(octet_length(key_hash)=32),
    batch_ref uuid,
    child_run_id uuid UNIQUE REFERENCES public.run_delegations(child_run_id) DEFERRABLE INITIALLY DEFERRED,
    cost_units bigint NOT NULL CHECK(cost_units BETWEEN 0 AND 1000000000),
    consumed_units bigint NOT NULL DEFAULT 0 CHECK(consumed_units>=0),
    returned_units bigint NOT NULL DEFAULT 0 CHECK(returned_units>=0),
    active boolean NOT NULL DEFAULT false,
    reserved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    released_at timestamptz,
    UNIQUE(parent_run_id,key_hash),
    UNIQUE(work_ref,batch_ref),
    FOREIGN KEY(batch_ref,parent_run_id,parent_attempt_id) REFERENCES public.runtime_delegation_batches(batch_ref,parent_run_id,parent_attempt_id),
    CHECK((kind='single')=(batch_ref IS NULL)),
    CHECK((kind='group')=(cost_units=0)),
    CHECK(kind<>'group' OR (NOT active AND child_run_id IS NULL)),
    CHECK(consumed_units+returned_units<=cost_units),
    CHECK(released_at IS NULL OR (NOT active AND consumed_units+returned_units=cost_units)),
    CHECK((child_run_id IS NOT NULL)=(consumed_units>0)),
    CHECK(child_run_id IS NULL OR (consumed_units=cost_units AND returned_units=0))
);
CREATE UNIQUE INDEX runtime_delegation_group_key_idx ON public.runtime_delegation_capacity(batch_ref) WHERE kind='group';
CREATE INDEX runtime_delegation_budget_idx ON public.runtime_delegation_capacity(deployment_id,actor_id,parent_run_id);
CREATE INDEX runtime_delegation_capacity_active_idx ON public.runtime_delegation_capacity(actor_id,parent_run_id) WHERE active;
CREATE INDEX runtime_delegation_single_active_idx ON public.runtime_delegation_capacity(reserved_at,work_ref) WHERE active AND kind='single';
CREATE INDEX runtime_delegation_charge_idx ON public.runtime_delegation_capacity ((CASE WHEN released_at IS NULL THEN 'infinity'::timestamptz ELSE reserved_at END)) WHERE kind<>'group';

CREATE TABLE public.runtime_delegation_slots (
    work_ref uuid PRIMARY KEY,
    batch_ref uuid NOT NULL,
    preview_ref uuid NOT NULL,
    ordinal integer NOT NULL,
    slot text NOT NULL,
    target_agent_id uuid NOT NULL,
    state text NOT NULL DEFAULT 'reserved' CHECK(state IN ('reserved','admitted','starting','running','unknown','stop_requested','succeeded','failed','denied','canceled')),
    child_run_id uuid UNIQUE REFERENCES public.run_delegations(child_run_id) DEFERRABLE INITIALLY DEFERRED,
    child_attempt_id uuid UNIQUE REFERENCES public.run_attempts(id),
    fence bigint NOT NULL DEFAULT 0 CHECK(fence>=0),
    permit_until timestamptz,
    needs_input boolean NOT NULL DEFAULT false,
    started_at timestamptz,
    finished_at timestamptz,
    FOREIGN KEY(batch_ref,preview_ref) REFERENCES public.runtime_delegation_batches(batch_ref,preview_ref),
    FOREIGN KEY(work_ref,batch_ref) REFERENCES public.runtime_delegation_capacity(work_ref,batch_ref),
    FOREIGN KEY(preview_ref,ordinal,slot,target_agent_id) REFERENCES public.runtime_delegation_approved_slots(preview_ref,ordinal,slot,target_agent_id),
    UNIQUE(batch_ref,ordinal),
    UNIQUE(batch_ref,slot),
    UNIQUE(batch_ref,target_agent_id),
    CHECK((state IN ('succeeded','failed','denied','canceled'))=(finished_at IS NOT NULL)),
    CHECK(child_attempt_id IS NULL OR child_run_id IS NOT NULL),
    CHECK(child_run_id IS NULL OR state NOT IN ('reserved','admitted','starting')),
    CHECK(state NOT IN ('admitted','starting') OR (permit_until IS NOT NULL AND fence>0)),
    CHECK(NOT needs_input OR (state='reserved' AND fence>0 AND permit_until IS NULL AND child_run_id IS NULL)),
    CHECK(state NOT IN ('running','succeeded') OR child_run_id IS NOT NULL)
);
CREATE INDEX runtime_delegation_permit_idx ON public.runtime_delegation_slots(permit_until) WHERE permit_until IS NOT NULL;
CREATE INDEX runtime_delegation_target_active_idx ON public.runtime_delegation_slots(target_agent_id) WHERE finished_at IS NULL;

CREATE TABLE public.runtime_delegation_events (
    batch_ref uuid NOT NULL,
    seq bigint NOT NULL CHECK(seq>0),
    slot text NOT NULL,
    state text NOT NULL,
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(batch_ref,seq),
    FOREIGN KEY(batch_ref,slot) REFERENCES public.runtime_delegation_slots(batch_ref,slot)
);

CREATE TABLE public.runtime_delegation_joins (
    batch_ref uuid PRIMARY KEY,
    parent_run_id uuid NOT NULL UNIQUE,
    parent_attempt_id uuid NOT NULL UNIQUE,
    result_id uuid NOT NULL UNIQUE,
    fingerprint bytea NOT NULL CHECK(octet_length(fingerprint)=32),
    group_revision bigint NOT NULL CHECK(group_revision>0),
    first_seen timestamptz NOT NULL,
    check_by timestamptz NOT NULL CHECK(check_by>=first_seen AND check_by<=first_seen+interval '60 seconds'),
    settled_at timestamptz,
    FOREIGN KEY(batch_ref,parent_run_id,parent_attempt_id) REFERENCES public.runtime_delegation_batches(batch_ref,parent_run_id,parent_attempt_id)
);
CREATE INDEX runtime_delegation_join_due_idx ON public.runtime_delegation_joins(check_by) WHERE settled_at IS NULL;

CREATE FUNCTION public.runtime_delegation_record_slot() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE v bigint;
BEGIN
    IF TG_OP='UPDATE' AND (
        OLD.finished_at IS NOT NULL OR NEW.fence<OLD.fence OR
        (OLD.child_run_id IS NOT NULL AND OLD.child_run_id IS DISTINCT FROM NEW.child_run_id) OR
        (OLD.child_attempt_id IS NOT NULL AND OLD.child_attempt_id IS DISTINCT FROM NEW.child_attempt_id)
    ) THEN
        RAISE EXCEPTION 'invalid runtime delegation slot transition' USING ERRCODE='23514';
    END IF;
    IF TG_OP='INSERT' OR NEW.state IS DISTINCT FROM OLD.state OR NEW.started_at IS DISTINCT FROM OLD.started_at THEN
        UPDATE runtime_delegation_batches SET revision=revision+1 WHERE batch_ref=NEW.batch_ref RETURNING revision INTO v;
        INSERT INTO runtime_delegation_events(batch_ref,seq,slot,state) VALUES(NEW.batch_ref,v,NEW.slot,NEW.state);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER runtime_delegation_slot_changed AFTER INSERT OR UPDATE ON public.runtime_delegation_slots
    FOR EACH ROW EXECUTE FUNCTION public.runtime_delegation_record_slot();

CREATE FUNCTION public.runtime_delegation_seal_group() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF NEW.state IN ('revoked','closed','expired') AND OLD.state='consumed' THEN
        UPDATE runtime_delegation_batches
            SET state='stopping',sealed_at=clock_timestamp(),revision=revision+1,
                seal_reason=CASE WHEN NEW.state='revoked' THEN 'revoked' ELSE 'parent_lost' END
            WHERE preview_ref=NEW.preview_ref AND finished_at IS NULL AND sealed_at IS NULL;
        UPDATE runtime_delegation_slots SET state='stop_requested',permit_until=NULL,fence=fence+1,needs_input=false
            WHERE preview_ref=NEW.preview_ref AND finished_at IS NULL AND state<>'stop_requested';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER runtime_delegation_seal_group AFTER UPDATE OF state ON public.runtime_delegation_authorizations
    FOR EACH ROW EXECUTE FUNCTION public.runtime_delegation_seal_group();

CREATE FUNCTION public.runtime_delegation_close_parent() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    UPDATE runtime_delegation_authorizations SET state='closed',closed_at=clock_timestamp(),revision=revision+1
        WHERE parent_run_id=NEW.id AND state='consumed'
        AND (NEW.status<>'running' OR NEW.cancel_request_id IS NOT NULL OR
            (parent_attempt_id IS NOT NULL AND parent_attempt_id IS DISTINCT FROM NEW.active_attempt_id));
    UPDATE runtime_delegation_joins SET settled_at=clock_timestamp() WHERE parent_run_id=NEW.id AND settled_at IS NULL
        AND (NEW.status<>'running' OR NEW.cancel_request_id IS NOT NULL OR parent_attempt_id IS DISTINCT FROM NEW.active_attempt_id);
    RETURN NEW;
END $$;
CREATE TRIGGER runtime_delegation_close_parent AFTER UPDATE OF status,active_attempt_id,cancel_request_id ON public.runs
    FOR EACH ROW WHEN (OLD.status IS DISTINCT FROM NEW.status OR OLD.active_attempt_id IS DISTINCT FROM NEW.active_attempt_id
        OR OLD.cancel_request_id IS DISTINCT FROM NEW.cancel_request_id)
    EXECUTE FUNCTION public.runtime_delegation_close_parent();

COMMIT;
