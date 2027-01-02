BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '90s';
SET LOCAL search_path = pg_catalog, public;

CREATE TABLE public.work_plan_principals (
    user_id uuid PRIMARY KEY,
    generation bigint NOT NULL CHECK (generation > 1),
    lost_at timestamptz NOT NULL
);

CREATE FUNCTION public.work_plan_retire_account() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
BEGIN
    IF OLD.disabled_at IS NULL AND OLD.deleted_at IS NULL AND
       (TG_OP = 'DELETE' OR NEW.disabled_at IS NOT NULL OR NEW.deleted_at IS NOT NULL) THEN
        INSERT INTO public.work_plan_principals AS p(user_id,generation,lost_at)
        VALUES (OLD.id,2,clock_timestamp())
        ON CONFLICT(user_id) DO UPDATE SET generation=p.generation+1, lost_at=excluded.lost_at;
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_plan_retire_account AFTER DELETE OR UPDATE OF disabled_at,deleted_at ON public.users
FOR EACH ROW EXECUTE FUNCTION public.work_plan_retire_account();
REVOKE ALL ON FUNCTION public.work_plan_retire_account() FROM PUBLIC;

CREATE TABLE public.work_plans (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_id uuid NOT NULL,
    owner_epoch bigint NOT NULL CHECK (owner_epoch>0),
    account_generation bigint NOT NULL CHECK (account_generation>0),
    incarnation bigint NOT NULL CHECK (incarnation>0),
    name text,
    goal text NOT NULL CHECK (goal IN ('draft','agent')),
    calendar text NOT NULL CHECK (calendar IN ('day','week','month')),
    zone text NOT NULL CHECK (length(zone) BETWEEN 1 AND 128 AND zone NOT IN ('Local','localtime')),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision>0),
    rule_version bigint NOT NULL DEFAULT 1 CHECK (rule_version>0 AND rule_version<=revision),
    enabled boolean NOT NULL,
    active_from timestamptz NOT NULL,
    coverage_from timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_adjudicated timestamptz,
    next_key text,
    next_at timestamptz,
    deleted_at timestamptz,
    replaced_by uuid REFERENCES public.work_plans(id) ON DELETE SET NULL,
    CHECK ((deleted_at IS NULL)=(name IS NOT NULL)),
    CHECK (name IS NULL OR (length(name) BETWEEN 1 AND 120 AND btrim(name)<>'')),
    CHECK (enabled=(next_at IS NOT NULL) AND enabled=(next_key IS NOT NULL)),
    CHECK (NOT enabled OR (deleted_at IS NULL AND replaced_by IS NULL)),
    CHECK (replaced_by IS DISTINCT FROM id),
    CONSTRAINT work_plans_coverage CHECK (coverage_from IS NULL OR (coverage_from>=created_at AND active_from>=coverage_from))
);
CREATE INDEX work_plans_due ON public.work_plans(next_at,id) WHERE enabled;
CREATE INDEX work_plans_owner ON public.work_plans(owner_id,created_at DESC,id) WHERE deleted_at IS NULL;
CREATE INDEX work_plans_retire ON public.work_plans(deleted_at) WHERE deleted_at IS NOT NULL;
CREATE UNIQUE INDEX work_plans_successor ON public.work_plans(replaced_by) WHERE replaced_by IS NOT NULL;

CREATE TABLE public.work_plan_rules (
    plan_id uuid NOT NULL REFERENCES public.work_plans(id) ON DELETE CASCADE,
    version bigint NOT NULL CHECK (version>0),
    calendar_version bigint NOT NULL DEFAULT 1 CHECK (calendar_version>0),
    local_time text NOT NULL CHECK (local_time ~ '^([01][0-9]|2[0-3]):[0-5][0-9]$'),
    day_no bigint NOT NULL CHECK (day_no BETWEEN 1 AND 31),
    template jsonb CHECK (jsonb_typeof(template)='object'),
    effective_from timestamptz NOT NULL,
    effective_to timestamptz,
    enabled boolean NOT NULL,
    PRIMARY KEY (plan_id,version),
    UNIQUE (plan_id,effective_from),
    CHECK (effective_to IS NULL OR effective_from<effective_to)
);
CREATE UNIQUE INDEX work_plan_rules_current ON public.work_plan_rules(plan_id) WHERE effective_to IS NULL;
ALTER TABLE public.work_plans ADD CONSTRAINT work_plans_current_rule
    FOREIGN KEY (id,rule_version) REFERENCES public.work_plan_rules(plan_id,version) DEFERRABLE INITIALLY DEFERRED;

CREATE TABLE public.work_plan_connections (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_id uuid NOT NULL,
    owner_epoch bigint NOT NULL CHECK (owner_epoch>0),
    public_key bytea NOT NULL CHECK (octet_length(public_key)=32),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL,
    revoked_at timestamptz,
    CHECK (expires_at>created_at)
);
CREATE INDEX work_plan_connections_owner ON public.work_plan_connections(owner_id,owner_epoch,expires_at) WHERE revoked_at IS NULL;
CREATE TABLE public.work_plan_objects (
    connection_id uuid NOT NULL REFERENCES public.work_plan_connections(id) ON DELETE CASCADE,
    object_ref text NOT NULL CHECK (btrim(object_ref)<>'' AND length(object_ref)<=128),
    label text NOT NULL CHECK (btrim(label)<>'' AND length(label)<=120),
    approved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    revoked_at timestamptz,
    PRIMARY KEY(connection_id,object_ref)
);

CREATE TABLE public.work_plan_bindings (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    plan_id uuid NOT NULL REFERENCES public.work_plans(id) ON DELETE CASCADE,
    connection_id uuid NOT NULL,
    object_ref text NOT NULL,
    bound_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    ended_at timestamptz,
    high_version bigint CHECK (high_version>=0),
    high_digest bytea CHECK (octet_length(high_digest)=32),
    UNIQUE (plan_id,id),
    FOREIGN KEY(connection_id,object_ref) REFERENCES public.work_plan_objects(connection_id,object_ref),
    CHECK ((high_version IS NULL)=(high_digest IS NULL)),
    CHECK (ended_at IS NULL OR (ended_at>=bound_at AND high_version IS NULL))
);
CREATE UNIQUE INDEX work_plan_bindings_current ON public.work_plan_bindings(connection_id,object_ref,plan_id) WHERE ended_at IS NULL;

CREATE TABLE public.work_plan_deliveries (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    connection_id uuid NOT NULL,
    delivery_id text NOT NULL CHECK (length(delivery_id) BETWEEN 1 AND 128),
    object_ref text NOT NULL,
    occurred_at timestamptz,
    source_version bigint CHECK (source_version>=0),
    content_digest bytea NOT NULL CHECK (octet_length(content_digest)=32),
    envelope_digest bytea NOT NULL CHECK (octet_length(envelope_digest)=32),
    regression boolean NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(connection_id,delivery_id),
    FOREIGN KEY(connection_id,object_ref) REFERENCES public.work_plan_objects(connection_id,object_ref)
);
CREATE INDEX work_plan_deliveries_expiry ON public.work_plan_deliveries(received_at);

CREATE TABLE public.work_plan_jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    plan_id uuid NOT NULL REFERENCES public.work_plans(id) ON DELETE CASCADE,
    source text NOT NULL CHECK (source IN ('timer','external')),
    rule_version bigint,
    binding_id uuid,
    delivery_ref uuid REFERENCES public.work_plan_deliveries(id) ON DELETE CASCADE,
    period_key text CHECK (period_key ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'),
    planned_at timestamptz,
    local_time text,
    utc_offset bigint CHECK (utc_offset BETWEEN -86400 AND 86400),
    skipped_time boolean NOT NULL DEFAULT false,
    due_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    status text NOT NULL DEFAULT 'received' CHECK (status IN ('received','pending','committed','ignored','needs_check')),
    reason text NOT NULL DEFAULT '',
    next_try timestamptz NOT NULL DEFAULT clock_timestamp(),
    processed_at timestamptz,
    FOREIGN KEY(plan_id,rule_version) REFERENCES public.work_plan_rules(plan_id,version),
    FOREIGN KEY(plan_id,binding_id) REFERENCES public.work_plan_bindings(plan_id,id),
    CHECK ((source='external')=(binding_id IS NOT NULL) AND (source='external')=(delivery_ref IS NOT NULL)),
    CHECK (source<>'timer' OR (rule_version IS NOT NULL AND period_key IS NOT NULL AND local_time IS NOT NULL AND skipped_time=(planned_at IS NULL))),
    CHECK (NOT skipped_time OR source='timer'),
    CHECK ((status IN ('received','pending'))=(processed_at IS NULL))
);
CREATE UNIQUE INDEX work_plan_jobs_scheduled ON public.work_plan_jobs(plan_id,planned_at) WHERE source='timer' AND planned_at IS NOT NULL;
CREATE UNIQUE INDEX work_plan_jobs_skipped ON public.work_plan_jobs(plan_id,local_time) WHERE skipped_time;
CREATE UNIQUE INDEX work_plan_jobs_delivery ON public.work_plan_jobs(delivery_ref,plan_id) WHERE delivery_ref IS NOT NULL;
CREATE INDEX work_plan_jobs_ready ON public.work_plan_jobs(next_try,due_at,id) WHERE processed_at IS NULL;
CREATE INDEX work_plan_jobs_history ON public.work_plan_jobs(plan_id,period_key,created_at);
CREATE INDEX work_plan_jobs_expiry ON public.work_plan_jobs(created_at) WHERE processed_at IS NOT NULL;

CREATE TABLE public.work_plan_periods (
    plan_id uuid NOT NULL REFERENCES public.work_plans(id) ON DELETE CASCADE,
    period_key text NOT NULL CHECK (period_key ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'),
    starts_at timestamptz NOT NULL,
    ends_at timestamptz NOT NULL,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision>0),
    manual_count bigint NOT NULL DEFAULT 0 CHECK (manual_count BETWEEN 0 AND 3),
    PRIMARY KEY(plan_id,period_key),
    CHECK (starts_at<=ends_at)
);
CREATE INDEX work_plan_periods_expiry ON public.work_plan_periods(ends_at);

CREATE TABLE public.work_plan_occurrences (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    plan_id uuid NOT NULL,
    period_key text NOT NULL,
    rule_version bigint NOT NULL,
    source text NOT NULL CHECK (source IN ('timer','external','manual')),
    manual_id uuid,
    manual_number bigint CHECK (manual_number BETWEEN 1 AND 3),
    manual_revision bigint,
    reason text CHECK (length(reason) BETWEEN 1 AND 1000),
    status text NOT NULL CHECK (status IN ('pending','created','skipped_overlap','missed','needs_check')),
    chosen_at timestamptz NOT NULL,
    resolved_at timestamptz,
    item_id uuid UNIQUE REFERENCES public.work_items(id) ON DELETE SET NULL,
    run_id uuid UNIQUE REFERENCES public.runs(id) ON DELETE SET NULL,
    launch_deadline timestamptz,
    launch_key_hash bytea UNIQUE CHECK (octet_length(launch_key_hash)=32),
    launch_fingerprint bytea CHECK (octet_length(launch_fingerprint)=32),
    claim_id uuid,
    next_attempt_at timestamptz,
    FOREIGN KEY(plan_id,period_key) REFERENCES public.work_plan_periods(plan_id,period_key) ON DELETE CASCADE,
    FOREIGN KEY(plan_id,rule_version) REFERENCES public.work_plan_rules(plan_id,version),
    CHECK ((source='manual')=(manual_id IS NOT NULL) AND (source='manual')=(manual_number IS NOT NULL) AND (source='manual')=(manual_revision IS NOT NULL)),
    CHECK (source='manual' OR reason IS NULL),
    CHECK (source<>'manual' OR status<>'skipped_overlap'),
    CHECK (item_id IS NULL OR (run_id IS NULL AND status='created' AND launch_deadline IS NULL)),
    CONSTRAINT work_plan_engine_link CHECK (run_id IS NULL OR (status IN ('created','needs_check') AND launch_deadline IS NOT NULL)),
    CHECK ((launch_key_hash IS NULL)=(launch_fingerprint IS NULL)),
    CHECK (status<>'pending' OR (launch_deadline IS NOT NULL AND next_attempt_at IS NOT NULL AND launch_key_hash IS NOT NULL AND resolved_at IS NULL))
);
CREATE UNIQUE INDEX work_plan_normal ON public.work_plan_occurrences(plan_id,period_key) WHERE manual_id IS NULL;
CREATE UNIQUE INDEX work_plan_manual ON public.work_plan_occurrences(plan_id,period_key,manual_id) WHERE manual_id IS NOT NULL;
CREATE UNIQUE INDEX work_plan_manual_number ON public.work_plan_occurrences(plan_id,period_key,manual_number) WHERE manual_number IS NOT NULL;
CREATE INDEX work_plan_outstanding ON public.work_plan_occurrences(plan_id,period_key) WHERE resolved_at IS NULL;
CREATE INDEX work_plan_results ON public.work_plan_occurrences(next_attempt_at NULLS FIRST,id) WHERE resolved_at IS NULL AND run_id IS NOT NULL;
CREATE INDEX work_plan_dispatch ON public.work_plan_occurrences(next_attempt_at,id) WHERE status='pending';

CREATE TABLE public.work_rosters (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text CHECK (length(name) BETWEEN 1 AND 120 AND btrim(name)<>''),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision>0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    closed_at timestamptz,
    stats_approved_at timestamptz,
    CHECK ((closed_at IS NULL)=(name IS NOT NULL))
);

CREATE TABLE public.work_roster_members (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    roster_id uuid NOT NULL REFERENCES public.work_rosters(id) ON DELETE CASCADE,
    user_id uuid NOT NULL,
    account_generation bigint NOT NULL CHECK (account_generation>0),
    role text NOT NULL CHECK (role IN ('invited','member','manager')),
    invited_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz,
    joined_at timestamptz,
    ended_at timestamptz,
    UNIQUE(roster_id,id),
    CHECK ((role='invited')=(joined_at IS NULL)),
    CHECK ((role='invited')=(expires_at IS NOT NULL)),
    CHECK (expires_at IS NULL OR expires_at>invited_at)
);
CREATE UNIQUE INDEX work_roster_manager ON public.work_roster_members(roster_id) WHERE role='manager' AND ended_at IS NULL;
CREATE UNIQUE INDEX work_roster_active ON public.work_roster_members(roster_id,user_id) WHERE ended_at IS NULL;
CREATE INDEX work_roster_mine ON public.work_roster_members(user_id,account_generation) WHERE ended_at IS NULL;
CREATE INDEX work_roster_invite_expiry ON public.work_roster_members(expires_at) WHERE role='invited' AND ended_at IS NULL;
CREATE TABLE public.work_roster_events (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    roster_id uuid NOT NULL,
    membership_id uuid NOT NULL,
    kind text NOT NULL CHECK (kind IN ('create','invite','accept','remove','leave','transfer','close','expired','disabled')),
    actor_member uuid,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY(roster_id,membership_id) REFERENCES public.work_roster_members(roster_id,id) ON DELETE CASCADE,
    FOREIGN KEY(roster_id,actor_member) REFERENCES public.work_roster_members(roster_id,id) ON DELETE CASCADE
);
CREATE INDEX work_roster_events_member ON public.work_roster_events(membership_id,created_at DESC);
CREATE INDEX work_roster_events_expiry ON public.work_roster_events(created_at);
CREATE TABLE public.work_roster_reports (
    roster_id uuid NOT NULL REFERENCES public.work_rosters(id) ON DELETE CASCADE,
    report_month date NOT NULL CHECK (extract(day FROM report_month)=1),
    gap_band text CHECK (gap_band IN ('5–9','10–19','20–49','50–99','100+')),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(roster_id,report_month)
);
REVOKE INSERT, UPDATE, DELETE ON public.work_plan_connections,public.work_plan_objects,public.work_roster_reports FROM PUBLIC;
COMMIT;
