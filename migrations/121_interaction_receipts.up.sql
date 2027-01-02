BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';
SET LOCAL search_path=pg_catalog,public;
LOCK TABLE public.work_mode,public.interaction_requests IN SHARE ROW EXCLUSIVE MODE;

CREATE TABLE public.interaction_receipt_control (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    deployment uuid NOT NULL UNIQUE,
    installed_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK(isfinite(installed_at)),
    generation bigint NOT NULL DEFAULT 1 CHECK(generation>0),
    drain_pending boolean NOT NULL DEFAULT false
);
INSERT INTO public.interaction_receipt_control(deployment)
VALUES ((SELECT deployment FROM public.work_mode WHERE singleton));

ALTER TABLE public.interaction_requests DROP CONSTRAINT interaction_requests_check6,
    ADD CONSTRAINT interaction_request_answer_retention CHECK(
        (decision IS NOT DISTINCT FROM 'answer')=(answer IS NOT NULL)
        OR (decision='answer' AND status IN ('delivered','ineffective') AND answer IS NULL AND body='{}'::jsonb)
    );
CREATE UNIQUE INDEX interaction_request_actor_kind ON public.interaction_requests(id,actor_id,kind);
CREATE INDEX interaction_requests_waiting ON public.interaction_requests(actor_id,deadline,id)
    WHERE status IN ('answered','execution_unknown');

CREATE TABLE public.interaction_receipts (
    request_ref uuid PRIMARY KEY,
    actor_id uuid NOT NULL,
    actor_generation bigint NOT NULL CHECK(actor_generation>0),
    deployment uuid NOT NULL REFERENCES public.interaction_receipt_control(deployment),
    kind text NOT NULL CHECK(kind IN ('question','approval')),
    decision text NOT NULL CHECK(decision IN ('approve','deny','responded','expired','canceled')),
    decided_at timestamptz NOT NULL CHECK(isfinite(decided_at)),
    ack_state text NOT NULL CHECK(ack_state IN ('pending','delivered','unknown')),
    retain_until timestamptz NOT NULL CHECK(isfinite(retain_until) AND retain_until>decided_at
        AND retain_until<=decided_at+interval '720 hours'),
    FOREIGN KEY(request_ref,actor_id,kind) REFERENCES public.interaction_requests(id,actor_id,kind) ON DELETE CASCADE,
    CHECK(decision<>'responded' OR kind='question'),
    CHECK(decision<>'approve' OR kind='approval'),
    CHECK(decision NOT IN ('expired','canceled') OR ack_state='unknown')
);
CREATE INDEX interaction_receipts_actor ON public.interaction_receipts(actor_id,actor_generation,decided_at DESC,request_ref DESC);
CREATE INDEX interaction_receipts_retention ON public.interaction_receipts(retain_until,request_ref);

CREATE FUNCTION public.interaction_guard_request() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    erased boolean;
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.status<>'pending' OR NEW.closed_reason IS NOT NULL OR NOT isfinite(NEW.deadline)
           OR NEW.deadline<=NEW.created_at OR NEW.body->>'kind' IS DISTINCT FROM NEW.kind
           OR NEW.body->>'tool' IS DISTINCT FROM NEW.tool OR NEW.body->>'environment' IS DISTINCT FROM NEW.environment THEN
            RAISE EXCEPTION 'invalid initial interaction state' USING ERRCODE='23514';
        END IF;
        RETURN NEW;
    END IF;
    erased:=NEW.body='{}'::jsonb AND NEW.answer IS NULL AND OLD.status=NEW.status
        AND OLD.status NOT IN ('pending','answered') AND OLD.deadline<=clock_timestamp();
    IF (OLD.id,OLD.run_id,OLD.attempt_id,OLD.fencing_token,OLD.request_id,OLD.policy_version,OLD.node_id,
        OLD.kind,OLD.tool,OLD.environment,OLD.credential_owner,OLD.actor_id,OLD.args_binding,OLD.created_at)
        IS DISTINCT FROM
       (NEW.id,NEW.run_id,NEW.attempt_id,NEW.fencing_token,NEW.request_id,NEW.policy_version,NEW.node_id,
        NEW.kind,NEW.tool,NEW.environment,NEW.credential_owner,NEW.actor_id,NEW.args_binding,NEW.created_at)
       OR NEW.deadline>OLD.deadline OR NOT isfinite(NEW.deadline)
       OR (OLD.body IS DISTINCT FROM NEW.body AND NOT erased)
       OR (OLD.closed_reason IS NOT NULL AND OLD.closed_reason IS DISTINCT FROM NEW.closed_reason)
       OR (OLD.decision IS NOT NULL AND ((OLD.decision,OLD.answered_by,OLD.answered_at)
           IS DISTINCT FROM (NEW.decision,NEW.answered_by,NEW.answered_at)
           OR (OLD.answer IS DISTINCT FROM NEW.answer AND NOT erased)))
       OR (OLD.acknowledged_at IS NOT NULL AND NEW.acknowledged_at IS DISTINCT FROM OLD.acknowledged_at)
       OR (OLD.child_run_id IS NOT NULL AND NEW.child_run_id IS DISTINCT FROM OLD.child_run_id) THEN
        RAISE EXCEPTION 'interaction binding or decision is immutable' USING ERRCODE='23514';
    END IF;
    IF OLD.status<>NEW.status AND NOT (
        (OLD.status='pending' AND NEW.status IN ('answered','expired','canceled','aborted')) OR
        (OLD.status='answered' AND NEW.status IN ('delivered','execution_unknown','ineffective')) OR
        (OLD.status='execution_unknown' AND NEW.status='started')
    ) THEN
        RAISE EXCEPTION 'invalid interaction transition' USING ERRCODE='23514';
    END IF;
    IF OLD.status='pending' AND NEW.status='answered' AND (
        NEW.answered_at<NEW.created_at OR NEW.answered_at>=NEW.deadline OR NEW.answered_at>clock_timestamp()
        OR NEW.closed_reason IS NOT NULL) THEN
        RAISE EXCEPTION 'invalid interaction decision time' USING ERRCODE='23514';
    END IF;
    IF OLD.status='answered' AND NEW.acknowledged_at IS NOT NULL AND (
        NEW.acknowledged_at<NEW.answered_at OR NEW.acknowledged_at>=NEW.deadline
        OR NEW.acknowledged_at>clock_timestamp() OR NEW.closed_reason IS NOT NULL
        OR (NEW.status='execution_unknown')<>(NEW.decision='approve')) THEN
        RAISE EXCEPTION 'invalid interaction confirmation' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER interaction_guard_request BEFORE INSERT OR UPDATE ON public.interaction_requests
    FOR EACH ROW EXECUTE FUNCTION public.interaction_guard_request();

CREATE FUNCTION public.interaction_guard_receipt() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        IF OLD.retain_until>clock_timestamp() AND EXISTS(
            SELECT FROM public.interaction_requests WHERE id=OLD.request_ref
        ) THEN
            RAISE EXCEPTION 'interaction receipt remains in use' USING ERRCODE='23514';
        END IF;
        RETURN OLD;
    END IF;
    IF TG_OP='INSERT' THEN
        IF pg_trigger_depth()<2 THEN
            RAISE EXCEPTION 'interaction receipt requires an original decision' USING ERRCODE='23514';
        END IF;
    ELSIF (OLD.request_ref,OLD.actor_id,OLD.actor_generation,OLD.deployment,OLD.kind,OLD.decision,OLD.decided_at)
        IS DISTINCT FROM (NEW.request_ref,NEW.actor_id,NEW.actor_generation,NEW.deployment,NEW.kind,NEW.decision,NEW.decided_at)
        OR NEW.retain_until>OLD.retain_until
        OR (NEW.ack_state<>OLD.ack_state AND (pg_trigger_depth()<2 OR OLD.ack_state<>'pending')) THEN
        RAISE EXCEPTION 'interaction receipt is immutable' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER interaction_guard_receipt BEFORE INSERT OR UPDATE OR DELETE ON public.interaction_receipts
    FOR EACH ROW EXECUTE FUNCTION public.interaction_guard_receipt();

CREATE FUNCTION public.interaction_capture_receipt() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    site uuid;
    installed timestamptz;
    stamp timestamptz;
    choice text;
    generation_at_request bigint;
    lost timestamptz;
BEGIN
    SELECT c.deployment,c.installed_at INTO STRICT site,installed
        FROM public.interaction_receipt_control c JOIN public.work_mode w USING(deployment)
        WHERE c.singleton AND w.singleton;
    IF OLD.status='pending' THEN
        SELECT generation,lost_at INTO generation_at_request,lost
            FROM public.work_plan_principals WHERE user_id=NEW.actor_id;
        IF lost>=NEW.created_at THEN
            IF NEW.decision IS NOT NULL THEN
                RAISE EXCEPTION 'interaction actor retired' USING ERRCODE='23514';
            END IF;
            RETURN NULL;
        END IF;
        stamp:=COALESCE(NEW.answered_at,clock_timestamp());
        choice:=CASE WHEN NEW.decision='answer' THEN 'responded'
            WHEN NEW.decision IS NOT NULL THEN NEW.decision
            WHEN NEW.status='expired' THEN 'expired' ELSE 'canceled' END;
        INSERT INTO public.interaction_receipts(request_ref,actor_id,actor_generation,deployment,kind,decision,decided_at,ack_state,retain_until)
        VALUES(NEW.id,NEW.actor_id,COALESCE(generation_at_request,1),site,NEW.kind,choice,stamp,
            CASE WHEN NEW.status='answered' THEN 'pending' ELSE 'unknown' END,stamp+interval '720 hours');
        IF NOT FOUND THEN
            RAISE EXCEPTION 'interaction receipt was not recorded' USING ERRCODE='23514';
        END IF;
    ELSIF OLD.status='answered' AND OLD.answered_at>=installed AND OLD.answered_at>clock_timestamp()-interval '720 hours' THEN
        UPDATE public.interaction_receipts
            SET ack_state=CASE WHEN NEW.acknowledged_at IS NULL THEN 'unknown' ELSE 'delivered' END
            WHERE request_ref=NEW.id AND actor_id=NEW.actor_id AND deployment=site AND ack_state='pending'
              AND decided_at=NEW.answered_at AND decision=CASE WHEN NEW.decision='answer' THEN 'responded' ELSE NEW.decision END;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'interaction receipt confirmation was not recorded' USING ERRCODE='23514';
        END IF;
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER interaction_capture_receipt AFTER UPDATE ON public.interaction_requests
    FOR EACH ROW WHEN (OLD.status<>NEW.status AND OLD.status IN ('pending','answered'))
    EXECUTE FUNCTION public.interaction_capture_receipt();

CREATE FUNCTION public.interaction_verify_receipt() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    site uuid;
    installed timestamptz;
BEGIN
    SELECT deployment,installed_at INTO STRICT site,installed FROM public.interaction_receipt_control WHERE singleton;
    IF OLD.status='answered' AND (OLD.answered_at<installed OR OLD.answered_at<=clock_timestamp()-interval '720 hours') THEN
        RETURN NULL;
    END IF;
    IF NEW.decision IS NULL AND EXISTS (
        SELECT FROM public.work_plan_principals WHERE user_id=NEW.actor_id AND lost_at>=NEW.created_at
    ) THEN
        RETURN NULL;
    END IF;
    IF NOT EXISTS (
        SELECT FROM public.interaction_receipts x WHERE x.request_ref=NEW.id AND x.actor_id=NEW.actor_id
          AND x.deployment=site AND x.kind=NEW.kind AND (NEW.answered_at IS NULL OR x.decided_at=NEW.answered_at)
          AND x.decision=CASE WHEN NEW.decision='answer' THEN 'responded' WHEN NEW.decision IS NOT NULL THEN NEW.decision
              WHEN NEW.status='expired' THEN 'expired' ELSE 'canceled' END
          AND x.ack_state=CASE WHEN NEW.acknowledged_at IS NOT NULL THEN 'delivered'
              WHEN NEW.status='answered' THEN 'pending' ELSE 'unknown' END
    ) THEN
        RAISE EXCEPTION 'interaction transition has no matching receipt' USING ERRCODE='23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER interaction_verify_receipt AFTER UPDATE ON public.interaction_requests
    FOR EACH ROW WHEN (OLD.status<>NEW.status AND OLD.status IN ('pending','answered'))
    EXECUTE FUNCTION public.interaction_verify_receipt();

CREATE FUNCTION public.interaction_guard_control() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='DELETE' OR pg_trigger_depth()<2 OR OLD.deployment<>NEW.deployment
        OR NEW.installed_at<>OLD.installed_at OR NEW.generation<>OLD.generation+1 THEN
        RAISE EXCEPTION 'interaction receipt boundary is immutable' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER interaction_guard_control BEFORE UPDATE OR DELETE ON public.interaction_receipt_control
    FOR EACH ROW EXECUTE FUNCTION public.interaction_guard_control();

CREATE FUNCTION public.interaction_advance_control() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    disabled boolean;
    was_disabled boolean;
    drain boolean;
    available boolean;
BEGIN
    IF (OLD.control_epoch,OLD.ready,OLD.mode='blocked',OLD.extensions->>'interactions')
        IS NOT DISTINCT FROM (NEW.control_epoch,NEW.ready,NEW.mode='blocked',NEW.extensions->>'interactions') THEN
        RETURN NULL;
    END IF;
    disabled:=COALESCE(NEW.extensions->>'interactions','disabled') NOT IN ('on','finishing');
    was_disabled:=COALESCE(OLD.extensions->>'interactions','disabled') NOT IN ('on','finishing');
    available:=NEW.verified AND NEW.ready AND NEW.mode<>'blocked';
    SELECT drain_pending OR disabled OR was_disabled INTO STRICT drain
        FROM public.interaction_receipt_control WHERE singleton AND deployment=NEW.deployment FOR UPDATE;
    UPDATE public.interaction_receipt_control SET generation=generation+1,drain_pending=drain AND NOT available
        WHERE singleton AND deployment=NEW.deployment;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'interaction receipt boundary is missing' USING ERRCODE='23514';
    END IF;
    IF available THEN
        UPDATE public.interaction_requests i
        SET status=CASE WHEN i.status='answered' THEN 'ineffective' WHEN i.status='pending' THEN 'aborted' ELSE i.status END,
            closed_reason='authority_changed'
        WHERE (i.status IN ('pending','answered') OR (i.status IN ('execution_unknown','delivered','started') AND i.closed_reason IS NULL))
          AND (drain OR (i.body->>'_control_epoch') IS DISTINCT FROM NEW.control_epoch::text);
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER interaction_advance_control AFTER UPDATE ON public.work_mode
    FOR EACH ROW EXECUTE FUNCTION public.interaction_advance_control();

REVOKE ALL ON TABLE public.interaction_receipts,public.interaction_receipt_control FROM PUBLIC;
REVOKE ALL ON FUNCTION public.interaction_guard_request(),public.interaction_guard_receipt(),
    public.interaction_capture_receipt(),public.interaction_verify_receipt(),
    public.interaction_guard_control(),public.interaction_advance_control() FROM PUBLIC;
COMMIT;
