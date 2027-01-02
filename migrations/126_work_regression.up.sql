BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';
SET LOCAL search_path = pg_catalog,public;

CREATE TABLE public.work_regression_manifests (
    manifest_ref text PRIMARY KEY CHECK (manifest_ref<>''),
    group_id uuid NOT NULL REFERENCES public.work_check_groups(id) ON DELETE CASCADE,
    lead_term uuid NOT NULL,
    binding_epoch bigint NOT NULL CHECK (binding_epoch>0),
    evidence_digest text NOT NULL,
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload)='object'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(group_id,manifest_ref),
    UNIQUE(group_id,evidence_digest)
);

CREATE TABLE public.work_regression_budgets (
    group_id uuid PRIMARY KEY,
    item_id uuid NOT NULL,
    policy_ref uuid NOT NULL REFERENCES public.work_check_policies(id) ON DELETE CASCADE,
    budget_key text NOT NULL UNIQUE,
    vector_digest text NOT NULL,
    configuration text NOT NULL,
    checkouts jsonb NOT NULL CHECK (jsonb_typeof(checkouts)='array'),
    used int NOT NULL DEFAULT 0 CHECK (used BETWEEN 0 AND 3),
    reserved int NOT NULL DEFAULT 0 CHECK (reserved BETWEEN 0 AND 1),
    last_seq bigint NOT NULL DEFAULT 0 CHECK (last_seq>=0),
    blocked text CHECK (blocked IN ('quarantined','code_failed')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(item_id,policy_ref,vector_digest,configuration),
    FOREIGN KEY(item_id,group_id) REFERENCES public.work_check_groups(item_id,id) ON DELETE CASCADE,
    CHECK (used+reserved<=3 AND used+reserved<=last_seq)
);

CREATE TABLE public.work_regression_custody (
    business_key text PRIMARY KEY CHECK (business_key<>''),
    provider_ref uuid NOT NULL,
    authority_ref text NOT NULL CHECK (authority_ref<>''),
    remote_ref text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    next_check_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    detached_at timestamptz,
    escalated_at timestamptz,
    receipt_ref text,
    cleared_at timestamptz,
    UNIQUE(provider_ref,business_key),
    CHECK (receipt_ref IS NULL OR detached_at IS NOT NULL)
);
CREATE INDEX work_regression_custody_pending ON public.work_regression_custody(provider_ref,next_check_at) WHERE cleared_at IS NULL;

CREATE TABLE public.work_regression_runs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    group_id uuid NOT NULL REFERENCES public.work_regression_budgets(group_id) ON DELETE CASCADE,
    seq bigint NOT NULL CHECK (seq>0),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision>0),
    incarnation bigint NOT NULL CHECK (incarnation>0),
    generation text NOT NULL,
    actor uuid NOT NULL,
    epoch bigint NOT NULL CHECK (epoch>0),
    lead_term uuid NOT NULL,
    connection_ref uuid NOT NULL,
    binding_epoch bigint NOT NULL CHECK (binding_epoch>0),
    provider_ref uuid NOT NULL,
    manifest_ref text NOT NULL,
    planning jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(planning)='object'),
    business_key text NOT NULL UNIQUE,
    remote_ref text,
    status text NOT NULL DEFAULT 'reserved' CHECK (status IN ('reserved','dispatching','running','unknown','stop_requested','verified','environment_failed','code_failed','canceled','quarantined')),
    reason text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    dispatch_until timestamptz NOT NULL,
    permitted_at timestamptz,
    accepted_at timestamptz,
    started_at timestamptz,
    ended_at timestamptz,
    superseded_at timestamptz,
    stop_requested_at timestamptz,
    sealed_at timestamptz,
    unknown_at timestamptz,
    escalated_at timestamptz,
    reviewed_at timestamptz,
    cost bigint CHECK (cost>=0),
    next_check_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_generation bigint NOT NULL DEFAULT 0 CHECK (lease_generation>=0),
    lease_until timestamptz,
    attempts int NOT NULL DEFAULT 0 CHECK (attempts>=0),
    applicable boolean NOT NULL DEFAULT false,
    proof_ref uuid UNIQUE,
    projection jsonb CHECK (jsonb_typeof(projection)='object'),
    dependencies text[] NOT NULL DEFAULT '{}',
    cleared_at timestamptz,
    UNIQUE(group_id,seq),
    UNIQUE(group_id,id),
    UNIQUE(group_id,id,proof_ref),
    UNIQUE(provider_ref,remote_ref),
    UNIQUE(group_id,id,seq),
    FOREIGN KEY(group_id,manifest_ref) REFERENCES public.work_regression_manifests(group_id,manifest_ref) ON DELETE CASCADE,
    FOREIGN KEY(provider_ref,business_key) REFERENCES public.work_regression_custody(provider_ref,business_key),
    CHECK (dispatch_until>created_at),
    CHECK ((accepted_at IS NULL)=(remote_ref IS NULL)),
    CHECK (remote_ref IS NULL OR remote_ref<>''),
    CHECK (accepted_at IS NULL OR permitted_at IS NOT NULL),
    CHECK (status<>'reserved' OR permitted_at IS NULL),
    CHECK (status<>'running' OR accepted_at IS NOT NULL),
    CHECK (status<>'verified' OR (ended_at IS NOT NULL AND accepted_at IS NOT NULL)),
    CHECK (NOT applicable OR (status='verified' AND superseded_at IS NULL AND proof_ref IS NOT NULL AND projection IS NOT NULL)),
    CHECK (cleared_at IS NULL OR status IN ('verified','environment_failed','code_failed','canceled','quarantined')),
    CHECK (cleared_at IS NULL OR permitted_at IS NULL OR (accepted_at IS NOT NULL AND ended_at IS NOT NULL) OR sealed_at IS NOT NULL)
);
CREATE UNIQUE INDEX work_regression_runs_active ON public.work_regression_runs(group_id) WHERE cleared_at IS NULL;
CREATE INDEX work_regression_runs_poll ON public.work_regression_runs(next_check_at,id) WHERE cleared_at IS NULL;
CREATE INDEX work_regression_runs_by_actor ON public.work_regression_runs(actor,epoch,id) WHERE cleared_at IS NULL;
CREATE INDEX work_regression_runs_service ON public.work_regression_runs(provider_ref,created_at);
CREATE INDEX work_regression_runs_connection ON public.work_regression_runs(connection_ref,id);

CREATE TABLE public.work_dispatch_permits (
    run_ref uuid PRIMARY KEY,
    group_id uuid NOT NULL,
    seq bigint NOT NULL CHECK (seq>0),
    permit_ref uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    issued_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    lease_generation bigint NOT NULL CHECK (lease_generation>0),
    UNIQUE(group_id,seq),
    FOREIGN KEY(group_id,run_ref,seq) REFERENCES public.work_regression_runs(group_id,id,seq) ON DELETE CASCADE,
    CHECK (expires_at>issued_at AND expires_at<=issued_at+interval '120 seconds')
);

COMMIT;
