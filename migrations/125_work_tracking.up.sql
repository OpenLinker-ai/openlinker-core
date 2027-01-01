BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';
SET LOCAL search_path = pg_catalog,public;

CREATE TABLE public.work_check_links (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    deployment uuid NOT NULL,
    actor uuid NOT NULL,
    epoch bigint NOT NULL CHECK (epoch>0),
    incarnation bigint NOT NULL CHECK (incarnation>0),
    provider_ref uuid NOT NULL,
    intent_id uuid NOT NULL,
    site text NOT NULL,
    state_digest text,
    generation text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL,
    used_at timestamptz,
    UNIQUE(deployment,actor,epoch,intent_id),
    CHECK (expires_at>created_at AND expires_at<=created_at+interval '5 minutes'),
    CHECK ((state_digest IS NULL)=(used_at IS NOT NULL))
);
CREATE INDEX work_check_links_cleanup ON public.work_check_links(expires_at);

CREATE TABLE public.work_check_connections (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    deployment uuid NOT NULL,
    actor uuid NOT NULL,
    epoch bigint NOT NULL CHECK (epoch>0),
    incarnation bigint NOT NULL CHECK (incarnation>0),
    provider_ref uuid NOT NULL,
    installation bigint NOT NULL CHECK (installation>0),
    installation_epoch bigint NOT NULL CHECK (installation_epoch>0),
    link_ref uuid NOT NULL UNIQUE,
    external_subject text NOT NULL,
    credential_ref text,
    evidence_ref text NOT NULL,
    scope_epoch bigint NOT NULL CHECK (scope_epoch>0),
    version bigint NOT NULL DEFAULT 1 CHECK (version>0),
    verified_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL,
    revoked_at timestamptz,
    UNIQUE(id,scope_epoch),
    UNIQUE(id,installation_epoch),
    CHECK (revoked_at IS NOT NULL OR credential_ref IS NOT NULL)
);
CREATE INDEX work_check_connections_person ON public.work_check_connections(actor,epoch,provider_ref) WHERE revoked_at IS NULL;
CREATE INDEX work_check_connections_expiry ON public.work_check_connections(expires_at);

CREATE TABLE public.work_connection_grants (
    connection_ref uuid NOT NULL,
    scope_epoch bigint NOT NULL CHECK (scope_epoch>0),
    target_ref uuid NOT NULL,
    repository bigint NOT NULL CHECK (repository>0),
    pull_id bigint NOT NULL CHECK (pull_id>0),
    purpose text NOT NULL CHECK (purpose IN ('read','configure','disclose','execute','checkout','charge','inspect')),
    evidence_ref text NOT NULL,
    verified_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    revoked_at timestamptz,
    PRIMARY KEY(connection_ref,scope_epoch,target_ref,purpose),
    UNIQUE(connection_ref,scope_epoch,repository,pull_id,purpose),
    FOREIGN KEY(connection_ref,scope_epoch) REFERENCES public.work_check_connections(id,scope_epoch) ON DELETE CASCADE
);
CREATE INDEX work_connection_grants_active ON public.work_connection_grants(connection_ref,purpose,expires_at) WHERE revoked_at IS NULL;

CREATE TABLE public.work_check_policies (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL REFERENCES public.work_items(id) ON DELETE CASCADE,
    required boolean NOT NULL,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision>0),
    fingerprint text NOT NULL CHECK (fingerprint<>''),
    settings jsonb NOT NULL CHECK (jsonb_typeof(settings)='object'),
    registered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(item_id,id,required)
);
CREATE UNIQUE INDEX work_check_policies_mandatory ON public.work_check_policies(item_id) WHERE required;

CREATE TABLE public.work_check_groups (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL,
    required boolean NOT NULL,
    policy_ref uuid NOT NULL UNIQUE,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision>0),
    lead_term uuid,
    connection_ref uuid REFERENCES public.work_check_connections(id) ON DELETE SET NULL,
    binding_digest text,
    binding_epoch bigint NOT NULL DEFAULT 1 CHECK (binding_epoch>0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    ended_at timestamptz,
    end_reason text,
    UNIQUE(item_id,id),
    FOREIGN KEY(item_id,policy_ref,required) REFERENCES public.work_check_policies(item_id,id,required) ON DELETE CASCADE,
    FOREIGN KEY(item_id,lead_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    CHECK ((ended_at IS NULL)=(end_reason IS NULL)),
    CHECK (required OR lead_term IS NOT NULL),
    CHECK (connection_ref IS NULL OR lead_term IS NOT NULL)
);
CREATE INDEX work_check_groups_lead ON public.work_check_groups(lead_term,id) WHERE ended_at IS NULL;
CREATE INDEX work_check_groups_connected ON public.work_check_groups(connection_ref,id) WHERE ended_at IS NULL;
CREATE UNIQUE INDEX work_check_groups_mandatory ON public.work_check_groups(item_id) WHERE required;

CREATE TABLE public.work_check_targets (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    group_id uuid NOT NULL REFERENCES public.work_check_groups(id) ON DELETE CASCADE,
    position smallint NOT NULL CHECK (position BETWEEN 1 AND 8),
    target_ref uuid NOT NULL,
    repository bigint NOT NULL CHECK (repository>0),
    pull_id bigint NOT NULL CHECK (pull_id>0),
    branch text NOT NULL CHECK (branch<>''),
    generation bigint NOT NULL DEFAULT 1 CHECK (generation>0),
    dirty_seq bigint NOT NULL DEFAULT 1 CHECK (dirty_seq>0),
    covered_seq bigint NOT NULL DEFAULT 0 CHECK (covered_seq>=0 AND covered_seq<=dirty_seq),
    lease_generation bigint NOT NULL DEFAULT 0 CHECK (lease_generation>=0),
    lease_until timestamptz,
    next_check_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    planned_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    attempts int NOT NULL DEFAULT 0 CHECK (attempts>=0),
    freshness text NOT NULL DEFAULT 'syncing' CHECK (freshness IN ('syncing','current','stale','incomplete','unauthorized')),
    observed_at timestamptz,
    evidence_epoch bigint NOT NULL DEFAULT 0 CHECK (evidence_epoch>=0),
    observation_ref uuid,
    evidence_digest text,
    snapshot jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(snapshot)='object'),
    UNIQUE(group_id,id),
    UNIQUE(group_id,position),
    UNIQUE(group_id,target_ref),
    UNIQUE(group_id,repository,pull_id),
    CHECK (freshness<>'current' OR (observation_ref IS NOT NULL AND observed_at IS NOT NULL AND evidence_digest IS NOT NULL AND covered_seq=dirty_seq))
);
CREATE INDEX work_check_targets_ready ON public.work_check_targets(next_check_at,id);
CREATE INDEX work_check_targets_source ON public.work_check_targets(repository,pull_id,group_id);
CREATE INDEX work_check_targets_lease ON public.work_check_targets(lease_until) WHERE lease_until IS NOT NULL;

CREATE TABLE public.work_check_observations (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    target_id uuid NOT NULL REFERENCES public.work_check_targets(id) ON DELETE CASCADE,
    evidence_epoch bigint NOT NULL CHECK (evidence_epoch>0),
    generation bigint NOT NULL CHECK (generation>0),
    covered_seq bigint NOT NULL CHECK (covered_seq>0),
    observed_at timestamptz NOT NULL,
    evidence_digest text NOT NULL,
    snapshot jsonb NOT NULL CHECK (jsonb_typeof(snapshot)='object'),
    UNIQUE(target_id,evidence_epoch),
    UNIQUE(target_id,id)
);

CREATE TABLE public.work_check_receipts (
    connection_ref uuid NOT NULL,
    installation_epoch bigint NOT NULL,
    delivery_id uuid NOT NULL,
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(connection_ref,installation_epoch,delivery_id),
    FOREIGN KEY(connection_ref,installation_epoch) REFERENCES public.work_check_connections(id,installation_epoch) ON DELETE CASCADE
);
CREATE INDEX work_check_receipts_time ON public.work_check_receipts(accepted_at);

CREATE TABLE public.work_target_contacts (
    group_id uuid NOT NULL,
    target_id uuid NOT NULL,
    observation_ref uuid NOT NULL,
    lead_term uuid NOT NULL,
    binding_epoch bigint NOT NULL CHECK (binding_epoch>0),
    stage int NOT NULL CHECK (stage>0),
    contacted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    remind_at timestamptz,
    PRIMARY KEY(target_id,observation_ref,lead_term,binding_epoch,stage),
    FOREIGN KEY(group_id,target_id) REFERENCES public.work_check_targets(group_id,id) ON DELETE CASCADE,
    FOREIGN KEY(target_id,observation_ref) REFERENCES public.work_check_observations(target_id,id) ON DELETE CASCADE,
    CHECK (remind_at IS NULL OR (remind_at>contacted_at AND remind_at<=contacted_at+interval '720 hours'))
);
CREATE INDEX work_target_contacts_due ON public.work_target_contacts(remind_at) WHERE remind_at IS NOT NULL;

CREATE TABLE public.work_check_previews (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    purpose text NOT NULL CHECK (purpose IN ('tracking','regression')),
    actor uuid NOT NULL,
    epoch bigint NOT NULL CHECK (epoch>0),
    item_id uuid NOT NULL REFERENCES public.work_items(id) ON DELETE CASCADE,
    lead_term uuid NOT NULL,
    group_id uuid,
    revision bigint NOT NULL CHECK (revision>0),
    generation text NOT NULL,
    fingerprint text NOT NULL,
    data jsonb NOT NULL CHECK (jsonb_typeof(data)='object'),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    used_at timestamptz,
    FOREIGN KEY(item_id,lead_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,group_id) REFERENCES public.work_check_groups(item_id,id) ON DELETE CASCADE,
    CHECK ((purpose='regression')=(group_id IS NOT NULL)),
    CHECK (expires_at>created_at AND expires_at<=created_at+interval '10 minutes')
);
CREATE INDEX work_check_previews_active ON public.work_check_previews(item_id,lead_term,expires_at) WHERE used_at IS NULL;
CREATE INDEX work_check_previews_cleanup ON public.work_check_previews(expires_at);

COMMIT;
